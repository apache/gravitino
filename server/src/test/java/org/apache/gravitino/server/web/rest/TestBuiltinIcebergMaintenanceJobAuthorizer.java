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
package org.apache.gravitino.server.web.rest;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;

import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestBuiltinIcebergMaintenanceJobAuthorizer {

  private static final String METALAKE = "metalake";

  private Config previousConfig;
  private Config config;

  @BeforeEach
  public void setUp() throws IllegalAccessException {
    previousConfig = GravitinoEnv.getInstance().config();
    config = Mockito.mock(Config.class);
    Mockito.when(config.get(Configs.ENABLE_AUTHORIZATION)).thenReturn(true);
    Mockito.when(config.get(Configs.SCHEMA_SEPARATOR)).thenReturn(":");
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", config, true);
  }

  @AfterEach
  public void tearDown() throws IllegalAccessException {
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", previousConfig, true);
  }

  @Test
  public void testRequiresModifyTableOnlyForMutatingTemplates() {
    Assertions.assertTrue(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable(
            "builtin-iceberg-rewrite-data-files"));
    Assertions.assertTrue(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable(
            "builtin-iceberg-rewrite-manifests"));
    Assertions.assertTrue(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable(
            "builtin-iceberg-expire-snapshots"));
    Assertions.assertTrue(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable(
            "builtin-iceberg-remove-orphan-files"));
    Assertions.assertTrue(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable(
            "builtin-iceberg-maintenance-task"));
    Assertions.assertFalse(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable("builtin-iceberg-update-stats"));
    Assertions.assertFalse(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable(
            "builtin-iceberg-update-manifest-stats"));
    Assertions.assertFalse(
        BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable("builtin-sparkpi"));
    Assertions.assertFalse(BuiltinIcebergMaintenanceJobAuthorizer.requiresModifyTable("custom"));
  }

  @Test
  public void testParseStandaloneTemplateTables() {
    Map<String, String> jobConf =
        ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "db.sample");
    List<NameIdentifier> tables =
        BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
            METALAKE, "builtin-iceberg-rewrite-data-files", jobConf);
    Assertions.assertEquals(
        List.of(NameIdentifier.of(METALAKE, "iceberg", "db", "sample")), tables);
  }

  @Test
  public void testParseNestedSchemaTableIdentifier() {
    Map<String, String> jobConf =
        ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "a.b.c.events");
    List<NameIdentifier> tables =
        BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
            METALAKE, "builtin-iceberg-expire-snapshots", jobConf);
    Assertions.assertEquals(
        List.of(NameIdentifier.of(METALAKE, "iceberg", "a:b:c", "events")), tables);
  }

  @Test
  public void testParseMaintenanceTaskTablesFromParams() {
    String tasks =
        "["
            + "{\"params\":{\"catalog_name\":\"iceberg\",\"table_identifier\":\"db.t1\"}},"
            + "{\"params\":{\"catalog_name\":\"iceberg\",\"table_identifier\":\"db.t2\"}},"
            + "{\"params\":{\"catalog_name\":\"iceberg\",\"table_identifier\":\"db.t1\"}}"
            + "]";
    List<NameIdentifier> tables =
        BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
            METALAKE, "builtin-iceberg-maintenance-task", ImmutableMap.of("tasks", tasks));
    Assertions.assertEquals(
        List.of(
            NameIdentifier.of(METALAKE, "iceberg", "db", "t1"),
            NameIdentifier.of(METALAKE, "iceberg", "db", "t2")),
        tables);
  }

  @Test
  public void testParseRejectsMissingStandaloneKeys() {
    IllegalArgumentException missingCatalog =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
                    METALAKE,
                    "builtin-iceberg-rewrite-manifests",
                    ImmutableMap.of("table_identifier", "db.t")));
    Assertions.assertTrue(missingCatalog.getMessage().contains("catalog_name"));

    IllegalArgumentException missingTable =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
                    METALAKE,
                    "builtin-iceberg-remove-orphan-files",
                    ImmutableMap.of("catalog_name", "iceberg")));
    Assertions.assertTrue(missingTable.getMessage().contains("table_identifier"));
  }

  @Test
  public void testParseRejectsInvalidTableIdentifier() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
                METALAKE,
                "builtin-iceberg-rewrite-data-files",
                ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "sample")));
  }

  @Test
  public void testParseRejectsInvalidMaintenanceTasks() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
                METALAKE, "builtin-iceberg-maintenance-task", ImmutableMap.of()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
                METALAKE,
                "builtin-iceberg-maintenance-task",
                ImmutableMap.of("tasks", "not-json")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            BuiltinIcebergMaintenanceJobAuthorizer.parseTargetTables(
                METALAKE,
                "builtin-iceberg-maintenance-task",
                ImmutableMap.of("tasks", "[{\"params\":{\"catalog_name\":\"iceberg\"}}]")));
  }

  @Test
  public void testAuthorizeSkipsWhenAuthorizationDisabled() {
    Mockito.when(config.get(Configs.ENABLE_AUTHORIZATION)).thenReturn(false);
    try (MockedStatic<MetadataAuthzHelper> helper = Mockito.mockStatic(MetadataAuthzHelper.class)) {
      BuiltinIcebergMaintenanceJobAuthorizer.authorize(
          METALAKE, "builtin-iceberg-rewrite-data-files", ImmutableMap.of());
      helper.verify(() -> MetadataAuthzHelper.checkAccess(any(), any(), any()), never());
    }
  }

  @Test
  public void testAuthorizeSkipsNonMutatingTemplates() {
    try (MockedStatic<MetadataAuthzHelper> helper = Mockito.mockStatic(MetadataAuthzHelper.class)) {
      BuiltinIcebergMaintenanceJobAuthorizer.authorize(
          METALAKE,
          "builtin-iceberg-update-stats",
          ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "db.t"));
      helper.verify(() -> MetadataAuthzHelper.checkAccess(any(), any(), any()), never());
    }
  }

  @Test
  public void testAuthorizeRequiresModifyTableOnEveryTarget() {
    NameIdentifier allowed = NameIdentifier.of(METALAKE, "iceberg", "db", "t1");
    NameIdentifier denied = NameIdentifier.of(METALAKE, "iceberg", "db", "t2");
    String tasks =
        "["
            + "{\"params\":{\"catalog_name\":\"iceberg\",\"table_identifier\":\"db.t1\"}},"
            + "{\"params\":{\"catalog_name\":\"iceberg\",\"table_identifier\":\"db.t2\"}}"
            + "]";

    try (MockedStatic<MetadataAuthzHelper> helper = Mockito.mockStatic(MetadataAuthzHelper.class)) {
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      eq(allowed),
                      eq(Entity.EntityType.TABLE),
                      eq(AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION)))
          .thenReturn(true);
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      eq(denied),
                      eq(Entity.EntityType.TABLE),
                      eq(AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION)))
          .thenReturn(false);

      ForbiddenException exception =
          Assertions.assertThrows(
              ForbiddenException.class,
              () ->
                  BuiltinIcebergMaintenanceJobAuthorizer.authorize(
                      METALAKE,
                      "builtin-iceberg-maintenance-task",
                      ImmutableMap.of("tasks", tasks)));
      Assertions.assertTrue(exception.getMessage().contains("MODIFY_TABLE"));
    }
  }

  @Test
  public void testAuthorizeAllowsWhenCallerCanModifyTable() {
    NameIdentifier table = NameIdentifier.of(METALAKE, "iceberg", "db", "sample");
    try (MockedStatic<MetadataAuthzHelper> helper = Mockito.mockStatic(MetadataAuthzHelper.class)) {
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      eq(table),
                      eq(Entity.EntityType.TABLE),
                      eq(AuthorizationExpressionConstants.MODIFY_TABLE_AUTHORIZATION_EXPRESSION)))
          .thenReturn(true);

      Assertions.assertDoesNotThrow(
          () ->
              BuiltinIcebergMaintenanceJobAuthorizer.authorize(
                  METALAKE,
                  "builtin-iceberg-rewrite-data-files",
                  ImmutableMap.of("catalog_name", "iceberg", "table_identifier", "db.sample")));
    }
  }
}
