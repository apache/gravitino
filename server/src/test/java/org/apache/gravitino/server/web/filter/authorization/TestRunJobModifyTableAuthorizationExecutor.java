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

package org.apache.gravitino.server.web.filter.authorization;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.dto.requests.JobRunRequest;
import org.apache.gravitino.exceptions.BadRequestException;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

public class TestRunJobModifyTableAuthorizationExecutor {

  @Test
  public void testBuiltInRewriteRequiresModifyTable() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "db.sample"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(false);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    AuthorizationRequestContext context = new AuthorizationRequestContext();
    assertFalse(executor.execute(context));
    assertEquals(
        NameIdentifier.of("ml", "iceberg"), metadataContext.get(Entity.EntityType.CATALOG));
    assertEquals(
        NameIdentifier.of("ml", "iceberg", "db"), metadataContext.get(Entity.EntityType.SCHEMA));
    assertEquals(
        NameIdentifier.of("ml", "iceberg", "db", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
    assertEquals(
        AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION,
        context.getOriginalAuthorizationExpression());
    verify(modifyTableEvaluator)
        .evaluate(anyMap(), anyMap(), any(AuthorizationRequestContext.class), any());
  }

  @Test
  public void testBuiltInUpdateStatsAllowsWhenModifyTablePasses() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-update-stats",
            ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "db.sample"));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
  }

  @Test
  public void testBuiltInUpdateManifestStatsRequiresModifyTable() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-update-manifest-stats",
            ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "db.sample"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(false);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertFalse(executor.execute(new AuthorizationRequestContext()));
    assertEquals(
        NameIdentifier.of("ml", "iceberg", "db", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
    verify(modifyTableEvaluator)
        .evaluate(anyMap(), anyMap(), any(AuthorizationRequestContext.class), any());
  }

  @Test
  public void testRestRewriteAuthorizesWarehouseCatalog() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of(
                "catalog_name",
                "allowed",
                "catalog_type",
                "rest",
                "warehouse_location",
                "secret",
                "table_identifier",
                "db.sample"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
    assertEquals(
        NameIdentifier.of("ml", "secret", "db", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
  }

  @Test
  public void testRestRewriteWithBlankWarehouseAuthorizesDefaultCatalog() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of(
                "catalog_name",
                "alias",
                "catalog_type",
                "rest",
                "warehouse_location",
                "",
                "table_identifier",
                "db.sample"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    try (MockedStatic<GravitinoEnv> envMock = mockStatic(GravitinoEnv.class)) {
      GravitinoEnv env = mock(GravitinoEnv.class);
      envMock.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.config()).thenReturn(null);

      assertTrue(executor.execute(new AuthorizationRequestContext()));
    }
    assertEquals(
        NameIdentifier.of("ml", "default_catalog", "db", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
  }

  @Test
  public void testRestRewriteWithBlankWarehouseUsesConfiguredDefaultCatalog() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of(
                "catalog_name",
                "alias",
                "catalog_type",
                "rest",
                "warehouse_location",
                "  ",
                "table_identifier",
                "db.sample",
                "spark_conf",
                "{\"spark.sql.catalog.alias.warehouse\":\"\"}"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    try (MockedStatic<GravitinoEnv> envMock = mockStatic(GravitinoEnv.class)) {
      GravitinoEnv env = mock(GravitinoEnv.class);
      Config config = mock(Config.class);
      envMock.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.config()).thenReturn(config);
      when(config.getRawString("gravitino.iceberg-rest.default-catalog-name")).thenReturn("lake");

      assertTrue(executor.execute(new AuthorizationRequestContext()));
    }
    assertEquals(
        NameIdentifier.of("ml", "lake", "db", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
  }

  @Test
  public void testRestRewriteWithDefaultCatalogAliasUsesConfiguredDefaultCatalog()
      throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of(
                "catalog_name",
                "alias",
                "catalog_type",
                "rest",
                "warehouse_location",
                "default_catalog",
                "table_identifier",
                "db.sample"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    try (MockedStatic<GravitinoEnv> envMock = mockStatic(GravitinoEnv.class)) {
      GravitinoEnv env = mock(GravitinoEnv.class);
      Config config = mock(Config.class);
      envMock.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.config()).thenReturn(config);
      when(config.getRawString("gravitino.iceberg-rest.default-catalog-name")).thenReturn("prod");

      assertTrue(executor.execute(new AuthorizationRequestContext()));
    }
    assertEquals(
        NameIdentifier.of("ml", "prod", "db", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
  }

  @Test
  public void testHadoopRewriteWithBlankWarehouseKeepsCatalogName() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of(
                "catalog_name",
                "demo",
                "catalog_type",
                "hadoop",
                "warehouse_location",
                "",
                "table_identifier",
                "db.events"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
    assertEquals(
        NameIdentifier.of("ml", "demo", "db", "events"),
        metadataContext.get(Entity.EntityType.TABLE));
  }

  @Test
  public void testSparkConfWarehouseOverridesJobConfWarehouse() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-expire-snapshots",
            ImmutableMap.of(
                "catalog_name",
                "allowed",
                "catalog_type",
                "hadoop",
                "warehouse_location",
                "file:///warehouse",
                "table_identifier",
                "db.sample",
                "spark_conf",
                "{\"spark.sql.catalog.allowed.type\":\"rest\","
                    + "\"spark.sql.catalog.allowed.warehouse\":\"secret\"}"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
    assertEquals(
        NameIdentifier.of("ml", "secret", "db", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
  }

  @Test
  public void testHadoopRewriteKeepsCatalogNameWhenWarehouseIsAPath() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of(
                "catalog_name",
                "demo",
                "catalog_type",
                "hadoop",
                "warehouse_location",
                "file:///warehouse",
                "table_identifier",
                "db.events"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
    assertEquals(
        NameIdentifier.of("ml", "demo", "db", "events"),
        metadataContext.get(Entity.EntityType.TABLE));
  }

  @Test
  public void testRestUpdateStatsChecksWarehouseAndCatalogName() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-update-stats",
            ImmutableMap.of(
                "catalog_name",
                "allowed",
                "catalog_type",
                "rest",
                "warehouse_location",
                "secret",
                "table_identifier",
                "db.sample"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    List<NameIdentifier> authorizedTables = new ArrayList<>();
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenAnswer(
            invocation -> {
              authorizedTables.add(metadataContext.get(Entity.EntityType.TABLE));
              return true;
            });
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
    assertEquals(
        Arrays.asList(
            NameIdentifier.of("ml", "secret", "db", "sample"),
            NameIdentifier.of("ml", "allowed", "db", "sample")),
        authorizedTables);
  }

  @Test
  public void testBuiltInRewriteRejectsInvalidSparkConf() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-expire-snapshots",
            ImmutableMap.of(
                "catalog_name",
                "iceberg",
                "table_identifier",
                "db.sample",
                "spark_conf",
                "{not_json}"));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    BadRequestException thrown =
        assertThrows(
            BadRequestException.class, () -> executor.execute(new AuthorizationRequestContext()));
    assertTrue(thrown.getMessage().contains("spark_conf"));
    verifyNoInteractions(modifyTableEvaluator);
  }

  @Test
  public void testBuiltInRewriteConvertsNestedSchemaIdentifier() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-rewrite-data-files",
            ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "a.b.sample"));
    Map<Entity.EntityType, NameIdentifier> metadataContext = metadataContext();
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext);
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    when(modifyTableEvaluator.evaluate(
            anyMap(), anyMap(), any(AuthorizationRequestContext.class), any()))
        .thenReturn(true);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
    assertEquals(
        NameIdentifier.of("ml", "iceberg"), metadataContext.get(Entity.EntityType.CATALOG));
    assertEquals(
        NameIdentifier.of("ml", "iceberg", "a:b", "sample"),
        metadataContext.get(Entity.EntityType.TABLE));
    assertEquals(
        NameIdentifier.of("ml", "iceberg", "a:b"), metadataContext.get(Entity.EntityType.SCHEMA));
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"  "})
  public void testBuiltInRewriteRejectsBlankCatalogName(String catalogName) throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-expire-snapshots",
            catalogName == null
                ? ImmutableMap.of("table_identifier", "db.sample")
                : ImmutableMap.of("catalog_name", catalogName, "table_identifier", "db.sample"));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    BadRequestException thrown =
        assertThrows(
            BadRequestException.class, () -> executor.execute(new AuthorizationRequestContext()));
    assertTrue(thrown.getMessage().contains("catalog_name"));
    verifyNoInteractions(modifyTableEvaluator);
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"  "})
  public void testBuiltInRewriteRejectsBlankTableIdentifier(String tableIdentifier)
      throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-expire-snapshots",
            tableIdentifier == null
                ? ImmutableMap.of("catalog_name", "iceberg")
                : ImmutableMap.of("catalog_name", "iceberg", "table_identifier", tableIdentifier));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    BadRequestException thrown =
        assertThrows(
            BadRequestException.class, () -> executor.execute(new AuthorizationRequestContext()));
    assertTrue(thrown.getMessage().contains("table_identifier"));
    verifyNoInteractions(modifyTableEvaluator);
  }

  @Test
  public void testBuiltInRewriteRejectsMissingTableIdentifier() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-expire-snapshots", ImmutableMap.of("catalog_name", "iceberg"));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    BadRequestException thrown =
        assertThrows(
            BadRequestException.class, () -> executor.execute(new AuthorizationRequestContext()));
    assertTrue(thrown.getMessage().contains("table_identifier"));
    verifyNoInteractions(modifyTableEvaluator);
  }

  @Test
  public void testBuiltInRewriteRejectsInvalidTableIdentifier() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-expire-snapshots",
            ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "sample"));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    BadRequestException thrown =
        assertThrows(
            BadRequestException.class, () -> executor.execute(new AuthorizationRequestContext()));
    assertTrue(thrown.getMessage().contains("schema.table"));
    verifyNoInteractions(modifyTableEvaluator);
  }

  @Test
  public void testBuiltInRewriteRejectsBlankIdentifierLevel() throws Exception {
    JobRunRequest request =
        new JobRunRequest(
            "builtin-iceberg-expire-snapshots",
            ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "db. .sample"));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    BadRequestException thrown =
        assertThrows(
            BadRequestException.class, () -> executor.execute(new AuthorizationRequestContext()));
    assertTrue(thrown.getMessage().contains("empty level"));
    verifyNoInteractions(modifyTableEvaluator);
  }

  @Test
  public void testMaintenanceTaskDoesNotRequireModifyTable() throws Exception {
    JobRunRequest request =
        new JobRunRequest("builtin-iceberg-maintenance-task", ImmutableMap.of("tasks", "[]"));
    RunJobModifyTableAuthorizationExecutor executor = createExecutor(request, metadataContext());
    AuthorizationExpressionEvaluator modifyTableEvaluator =
        mock(AuthorizationExpressionEvaluator.class);
    FieldUtils.writeField(executor, "modifyTableExpressionEvaluator", modifyTableEvaluator, true);

    assertTrue(executor.execute(new AuthorizationRequestContext()));
    verifyNoInteractions(modifyTableEvaluator);
  }

  private static Map<Entity.EntityType, NameIdentifier> metadataContext() {
    Map<Entity.EntityType, NameIdentifier> metadataContext = new HashMap<>();
    metadataContext.put(Entity.EntityType.METALAKE, NameIdentifier.of("ml"));
    return metadataContext;
  }

  private static RunJobModifyTableAuthorizationExecutor createExecutor(
      JobRunRequest request, Map<Entity.EntityType, NameIdentifier> metadataContext) {
    return new RunJobModifyTableAuthorizationExecutor(
        request, metadataContext, Collections.emptyMap());
  }
}
