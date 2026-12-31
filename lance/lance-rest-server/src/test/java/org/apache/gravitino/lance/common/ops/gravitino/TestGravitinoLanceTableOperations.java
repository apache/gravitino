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

package org.apache.gravitino.lance.common.ops.gravitino;

import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_VERSION;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedHashMap;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.EntityCombinedTable;
import org.apache.gravitino.connector.MaskAndOmitKeys;
import org.apache.gravitino.lance.common.config.LanceConfig;
import org.apache.gravitino.lance.common.ops.LanceMetadataFilter;
import org.apache.gravitino.lance.common.ops.gravitino.GravitinoLanceTableAlterHandler.AlterColumnsGravitinoLance;
import org.apache.gravitino.lance.common.ops.gravitino.GravitinoLanceTableAlterHandler.DropColumns;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.secret.SupportsSecrets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.lance.namespace.errors.InvalidInputException;
import org.lance.namespace.model.AlterColumnsEntry;
import org.lance.namespace.model.AlterTableAlterColumnsRequest;
import org.lance.namespace.model.AlterTableAlterColumnsResponse;
import org.lance.namespace.model.AlterTableDropColumnsRequest;
import org.lance.namespace.model.AlterTableDropColumnsResponse;
import org.mockito.Mockito;

class TestGravitinoLanceTableOperations {

  @Test
  void testDropColumnsHandlerBuildsChangesAndSetsVersion() {
    AlterTableDropColumnsRequest request = new AlterTableDropColumnsRequest();
    request.setColumns(List.of("col1", "col2"));

    DropColumns handler = new DropColumns();

    TableChange[] changes = handler.buildGravitinoTableChange(request);
    Assertions.assertEquals(2, changes.length);

    Table table = Mockito.mock(Table.class);
    Mockito.when(table.properties()).thenReturn(Map.of(LANCE_TABLE_VERSION, "7"));

    AlterTableDropColumnsResponse response = handler.handle(table, request);
    Assertions.assertEquals(7L, response.getVersion());
  }

  @Test
  void testAlterColumnsHandlerBuildsChangesAndSetsVersion() {
    AlterTableAlterColumnsRequest request = new AlterTableAlterColumnsRequest();
    AlterColumnsEntry alteration = new AlterColumnsEntry();
    alteration.setPath("c1");
    alteration.setRename("c1_new");
    request.setAlterations(List.of(alteration));

    AlterColumnsGravitinoLance handler = new AlterColumnsGravitinoLance();

    TableChange[] changes = handler.buildGravitinoTableChange(request);
    Assertions.assertEquals(1, changes.length);

    Table table = Mockito.mock(Table.class);
    Mockito.when(table.properties()).thenReturn(Map.of(LANCE_TABLE_VERSION, "3"));

    AlterTableAlterColumnsResponse response = handler.handle(table, request);
    Assertions.assertEquals(3L, response.getVersion());
  }

  @Test
  void testAlterColumnsHandlerRejectsUnsupportedFields() {
    AlterTableAlterColumnsRequest request = new AlterTableAlterColumnsRequest();
    AlterColumnsEntry alteration = new AlterColumnsEntry();
    alteration.setPath("c1");
    alteration.setRename("c1_new");
    alteration.setNullable(Boolean.TRUE);
    request.setAlterations(List.of(alteration));

    AlterColumnsGravitinoLance handler = new AlterColumnsGravitinoLance();

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class, () -> handler.buildGravitinoTableChange(request));
    Assertions.assertEquals(
        "Only RENAME alteration is supported currently.", exception.getMessage());
  }

  @ParameterizedTest
  @CsvSource(
      value = {"NULL", "false", "true"},
      nullValues = "NULL")
  void testDeregisterLegacyRegisteredTable(String external) {
    Table table = Mockito.mock(Table.class);
    Map<String, String> properties =
        new HashMap<>(
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                "lance.register",
                "true",
                "location",
                "/existing"));
    if (external != null) {
      properties.put(Table.PROPERTY_EXTERNAL, external);
    }
    Mockito.when(table.properties()).thenReturn(properties);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(tableCatalog.loadTable(Mockito.any(NameIdentifier.class))).thenReturn(table);
    Mockito.when(tableCatalog.dropTable(Mockito.any(NameIdentifier.class))).thenReturn(true);

    Assertions.assertEquals(
        "/existing",
        operations(tableCatalog).deregisterTable("catalog.schema.table", ".").getLocation());

    Mockito.verify(tableCatalog).dropTable(NameIdentifier.of("schema", "table"));
    Mockito.verify(tableCatalog, Mockito.never()).purgeTable(Mockito.any());
  }

  @Test
  void testDeregisterTableRejectsManagedTable() {
    // Mock a managed table (no PROPERTY_EXTERNAL=true)
    Table managedTable = Mockito.mock(Table.class);
    Mockito.when(managedTable.properties())
        .thenReturn(new HashMap<>(Map.of(Table.PROPERTY_TABLE_FORMAT, "lance")));

    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(tableCatalog.loadTable(Mockito.any(NameIdentifier.class)))
        .thenReturn(managedTable);

    Catalog catalog = Mockito.mock(Catalog.class);

    GravitinoLanceNamespaceWrapper wrapper = Mockito.mock(GravitinoLanceNamespaceWrapper.class);
    Mockito.when(wrapper.loadAndValidateLakehouseCatalog(Mockito.anyString())).thenReturn(catalog);
    // In auxiliary mode the catalog is accessed through the namespace wrapper's dispatcher rather
    // than catalog.asTableCatalog() directly, so stub the wrapper routing accordingly.
    Mockito.when(wrapper.asTableCatalog(catalog)).thenReturn(tableCatalog);

    GravitinoLanceTableOperations ops = new GravitinoLanceTableOperations(wrapper);

    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> ops.deregisterTable("catalog.schema.table", "."));
    Assertions.assertTrue(exception.getMessage().contains("only supports external tables"));

    // Verify dropTable was never called — the guard must reject before reaching the catalog layer.
    Mockito.verify(tableCatalog, Mockito.never()).dropTable(Mockito.any());
  }

  @Test
  void testOverwriteRejectsDictionarySchemaBeforeCallingTheCatalog() throws Exception {
    var encoding = new DictionaryEncoding(0, false, new ArrowType.Int(32, true));
    var child =
        new Field("item", new FieldType(true, ArrowType.Utf8.INSTANCE, encoding), List.of());
    var field = new Field("items", FieldType.nullable(ArrowType.List.INSTANCE), List.of(child));
    var bytes = new ByteArrayOutputStream();
    try (var channel = new WriteChannel(Channels.newChannel(bytes))) {
      MessageSerializer.serialize(channel, new Schema(List.of(field)));
    }
    var wrapper = Mockito.mock(GravitinoLanceNamespaceWrapper.class);
    var operations = new GravitinoLanceTableOperations(wrapper);
    Mockito.when(wrapper.asTableOps()).thenReturn(operations);
    var headers = Mockito.mock(HttpHeaders.class);
    Mockito.when(headers.getRequestHeaders()).thenReturn(new MultivaluedHashMap<>());
    var rest = new org.apache.gravitino.lance.service.rest.LanceTableOperations(wrapper);

    try (var response =
        rest.createTable(
            "catalog.schema.table", "overwrite", ".", null, null, headers, bytes.toByteArray())) {
      Assertions.assertEquals(400, response.getStatus());
      Assertions.assertTrue(response.getEntity().toString().contains("items.item"));
    }
    Mockito.verify(wrapper).asTableOps();
    Mockito.verifyNoMoreInteractions(wrapper);
  }

  @Test
  void testCreateAndDeclareResolveOptionsFromTheReturnedTable() {
    String key = "lance.storage.aws_secret_access_key";
    var catalog = Mockito.mock(Catalog.class);
    var table = Mockito.mock(Table.class);
    var tableCatalog = Mockito.mock(TableCatalog.class);
    var wrapper = Mockito.mock(GravitinoLanceNamespaceWrapper.class);
    var ident = NameIdentifier.of("schema", "table");
    var properties = Map.of(key, "******", "lance.storage.region", "test-region");
    Mockito.when(catalog.name()).thenReturn("catalog");
    Mockito.when(table.properties()).thenReturn(properties);
    Mockito.when(wrapper.loadAndValidateLakehouseCatalog("catalog")).thenReturn(catalog);
    Mockito.when(wrapper.asTableCatalog(catalog)).thenReturn(tableCatalog);
    Mockito.when(
            tableCatalog.createTable(
                Mockito.eq(ident), Mockito.any(), Mockito.isNull(), Mockito.anyMap()))
        .thenReturn(table);
    Mockito.when(wrapper.tableSecrets("catalog", ident, table))
        .thenReturn(Map.of(key, "fixture-value"), Map.of());
    var operations = new GravitinoLanceTableOperations(wrapper);

    var create =
        operations.createTable("catalog.schema.table", "create", ".", "/create", Map.of(), null);
    var declare = operations.declareTable("catalog.schema.table", ".", "/declare", Map.of());
    Assertions.assertEquals(
        Map.of("aws_secret_access_key", "fixture-value", "region", "test-region"),
        create.getStorageOptions());
    Assertions.assertEquals(
        Map.of("aws_secret_access_key", "******", "region", "test-region"),
        declare.getStorageOptions());
    Assertions.assertEquals(properties, create.getProperties());
    Assertions.assertEquals(properties, declare.getProperties());
    Mockito.verify(tableCatalog, Mockito.never()).loadTable(Mockito.any());
    Mockito.verify(wrapper, Mockito.never()).propsWithSecrets(Mockito.any());
  }

  @Test
  void testCatalogStorageOptionsFallbackToMaskedPropertiesOnSecretError() {
    String key = "lance.storage.aws_secret_access_key";
    var catalog = Mockito.mock(Catalog.class);
    var table = Mockito.mock(Table.class);
    var tableCatalog = Mockito.mock(TableCatalog.class);
    var wrapper = Mockito.mock(GravitinoLanceNamespaceWrapper.class);
    var ident = NameIdentifier.of("schema", "table");
    Mockito.when(catalog.name()).thenReturn("catalog");
    Mockito.when(catalog.properties())
        .thenReturn(Map.of(key, "******", "lance.storage.region", "catalog-region"));
    Mockito.when(table.properties()).thenReturn(Map.of("format", "lance"));
    Mockito.when(wrapper.loadAndValidateLakehouseCatalog("catalog")).thenReturn(catalog);
    Mockito.when(wrapper.asTableCatalog(catalog)).thenReturn(tableCatalog);
    Mockito.when(
            tableCatalog.createTable(
                Mockito.eq(ident), Mockito.any(), Mockito.isNull(), Mockito.anyMap()))
        .thenReturn(table);
    Mockito.when(wrapper.propsWithSecrets(catalog))
        .thenThrow(new IllegalStateException("Secret provider unavailable"));

    var operations = new GravitinoLanceTableOperations(wrapper);
    var create =
        operations.createTable("catalog.schema.table", "create", ".", "/create", Map.of(), null);
    Assertions.assertEquals(
        Map.of("aws_secret_access_key", "******", "region", "catalog-region"),
        create.getStorageOptions());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testAuxTableSecretsUseTheReturnedSnapshot(boolean includeStaticCredentials)
      throws Exception {
    String key = "lance.storage.aws_secret_access_key";
    String regionKey = "lance.storage.region";
    String regionUrn = "urn:gravitino-secret:memory:catalog:9:" + regionKey;
    Table connectorTable = Mockito.mock(Table.class);
    Mockito.when(connectorTable.properties())
        .thenReturn(
            Map.of(
                key,
                "fixture-value",
                regionKey,
                regionUrn,
                StringIdentifier.ID_KEY,
                StringIdentifier.fromId(5L).toString()));
    var snapshot =
        EntityCombinedTable.of(connectorTable)
            .withHiddenProperties(
                MaskAndOmitKeys.of(Set.of(key, regionKey), Set.of(StringIdentifier.ID_KEY)));
    var config = new LanceConfig(Map.of(LanceConfig.METALAKE_NAME.getKey(), "test_metalake"));
    var wrapper =
        new GravitinoLanceNamespaceWrapper(config, true) {
          @Override
          CatalogOperator createCatalogOperator(String metalakeName) {
            return Mockito.mock(CatalogOperator.class);
          }
        };
    wrapper.asTableOps();
    wrapper.setMetadataFilter(
        new LanceMetadataFilter() {
          @Override
          public boolean canReadTable(String catalogName, String schemaName, String tableName) {
            return true;
          }

          @Override
          public boolean canUseSecrets(Entity.EntityType entityType, String... names) {
            Assertions.assertEquals(Entity.EntityType.TABLE, entityType);
            Assertions.assertArrayEquals(new String[] {"cat", "schema", "table"}, names);
            return true;
          }

          @Override
          public boolean canIncludeCredentialSecrets(
              Entity.EntityType entityType, String... names) {
            return includeStaticCredentials;
          }
        });
    var env = GravitinoEnv.getInstance();
    Object previous = FieldUtils.readField(env, "secretManager", true);
    Object previousStore = FieldUtils.readField(env, "entityStore", true);
    try {
      var store = Mockito.mock(EntityStore.class);
      var registration = Mockito.mock(TableEntity.class);
      Mockito.when(registration.id()).thenReturn(6L, 5L);
      Mockito.when(
              store.getTableForReconciliation(
                  NameIdentifier.of("test_metalake", "cat", "schema", "table")))
          .thenReturn(registration)
          .thenThrow(new IOException("Unavailable registration"))
          .thenReturn(registration);
      FieldUtils.writeField(env, "entityStore", store, true);
      var manager = Mockito.mock(SecretManager.class);
      FieldUtils.writeField(env, "secretManager", manager, true);
      var expected = includeStaticCredentials ? Map.of(key, "fixture-value") : Map.of();
      var identifier = NameIdentifier.of("schema", "table");
      // A grant on a replacement or an unverifiable registration cannot unlock this snapshot.
      Assertions.assertTrue(wrapper.tableSecrets("cat", identifier, snapshot).isEmpty());
      Assertions.assertTrue(wrapper.tableSecrets("cat", identifier, snapshot).isEmpty());
      Mockito.verifyNoInteractions(manager);
      Assertions.assertEquals(expected, wrapper.tableSecrets("cat", identifier, snapshot));
      Mockito.verifyNoInteractions(manager);
      Assertions.assertEquals(Map.of(key, "******", regionKey, "******"), snapshot.properties());
      Mockito.verify(connectorTable, Mockito.never()).supportsSecrets();
    } finally {
      FieldUtils.writeField(env, "entityStore", previousStore, true);
      FieldUtils.writeField(env, "secretManager", previous, true);
    }
  }

  @Test
  void testStandaloneDoesNotMixReplacementSecretsWithSnapshot() {
    String key = "lance.storage.aws_secret_access_key";
    String endpoint = "lance.storage.endpoint";
    var config = new LanceConfig(Map.of(LanceConfig.METALAKE_NAME.getKey(), "test_metalake"));
    var operator = Mockito.mock(GravitinoLanceNamespaceWrapper.CatalogOperator.class);
    var wrapper =
        new GravitinoLanceNamespaceWrapper(config, false) {
          @Override
          CatalogOperator createCatalogOperator(String metalakeName) {
            return operator;
          }
        };
    var catalog = Mockito.mock(Catalog.class);
    Mockito.when(catalog.name()).thenReturn("cat");
    Mockito.when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    Mockito.when(catalog.provider()).thenReturn("lakehouse-generic");
    Mockito.when(operator.loadCatalog("cat")).thenReturn(catalog);
    var tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(catalog.asTableCatalog()).thenReturn(tableCatalog);
    var snapshot = Mockito.mock(Table.class);
    var replacement = Mockito.mock(Table.class);
    Mockito.when(snapshot.properties())
        .thenReturn(
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                Table.PROPERTY_LOCATION,
                "/original",
                key,
                "******",
                endpoint,
                "old-endpoint"));
    Mockito.when(replacement.properties())
        .thenReturn(
            Map.of(
                Table.PROPERTY_TABLE_FORMAT,
                "lance",
                Table.PROPERTY_LOCATION,
                "/replacement",
                key,
                "******",
                endpoint,
                "new-endpoint"));
    var identifier = NameIdentifier.of("schema", "table");
    Mockito.when(tableCatalog.loadTable(identifier)).thenReturn(snapshot, replacement);
    var nameBasedSecrets = Mockito.mock(SupportsSecrets.class);
    Mockito.when(snapshot.supportsSecrets()).thenReturn(nameBasedSecrets);
    Mockito.when(nameBasedSecrets.getSecrets()).thenReturn(Map.of(key, "new-credential"));

    var operations = wrapper.asTableOps();
    var first = operations.describeTable("cat.schema.table", ".", Optional.empty(), true, false);
    Assertions.assertEquals("/original", first.getLocation());
    Assertions.assertEquals(
        Map.of("aws_secret_access_key", "******", "endpoint", "old-endpoint"),
        first.getStorageOptions());
    var second = operations.describeTable("cat.schema.table", ".", Optional.empty(), true, false);
    Assertions.assertEquals("/replacement", second.getLocation());
    Assertions.assertEquals(
        Map.of("aws_secret_access_key", "******", "endpoint", "new-endpoint"),
        second.getStorageOptions());
    Mockito.verifyNoInteractions(nameBasedSecrets);
  }

  @Test
  void testDescribeTableRejectsNonLanceTable() {
    TableCatalog tableCatalog = tableCatalogWithTable("delta");
    GravitinoLanceTableOperations ops = operations(tableCatalog);

    InvalidInputException exception =
        Assertions.assertThrows(
            InvalidInputException.class,
            () ->
                ops.describeTable(
                    "catalog.schema.table", ".", java.util.Optional.empty(), false, false));

    Assertions.assertTrue(exception.getMessage().contains("not a Lance table"));
    Assertions.assertEquals("", exception.getDetail());
  }

  @Test
  void testTableExistsTreatsNonLanceTableAsAbsent() {
    TableCatalog tableCatalog = tableCatalogWithTable("delta");
    GravitinoLanceTableOperations ops = operations(tableCatalog);

    Assertions.assertFalse(ops.tableExists("catalog.schema.table", "."));
    Mockito.verify(tableCatalog, Mockito.never()).tableExists(Mockito.any());
  }

  @Test
  void testDropTableRejectsNonLanceTableBeforePurge() {
    TableCatalog tableCatalog = tableCatalogWithTable("delta");
    GravitinoLanceTableOperations ops = operations(tableCatalog);

    Assertions.assertThrows(
        InvalidInputException.class, () -> ops.dropTable("catalog.schema.table", "."));

    Mockito.verify(tableCatalog, Mockito.never()).purgeTable(Mockito.any());
  }

  @Test
  void testDeregisterTableRejectsNonLanceTableBeforeDrop() {
    TableCatalog tableCatalog = tableCatalogWithTable("delta");
    GravitinoLanceTableOperations ops = operations(tableCatalog);

    Assertions.assertThrows(
        InvalidInputException.class, () -> ops.deregisterTable("catalog.schema.table", "."));

    Mockito.verify(tableCatalog, Mockito.never()).dropTable(Mockito.any());
  }

  @Test
  void testAlterTableRejectsNonLanceTableBeforeAlter() {
    TableCatalog tableCatalog = tableCatalogWithTable("delta");
    GravitinoLanceTableOperations ops = operations(tableCatalog);
    AlterTableDropColumnsRequest request = new AlterTableDropColumnsRequest();
    request.setColumns(List.of("col1"));

    Assertions.assertThrows(
        InvalidInputException.class, () -> ops.alterTable("catalog.schema.table", ".", request));

    Mockito.verify(tableCatalog, Mockito.never()).alterTable(Mockito.any(), Mockito.any());
  }

  private static TableCatalog tableCatalogWithTable(String format) {
    Table table = Mockito.mock(Table.class);
    Mockito.when(table.properties())
        .thenReturn(Map.of(Table.PROPERTY_TABLE_FORMAT, format, Table.PROPERTY_EXTERNAL, "true"));
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(tableCatalog.loadTable(Mockito.any(NameIdentifier.class))).thenReturn(table);
    return tableCatalog;
  }

  private static GravitinoLanceTableOperations operations(TableCatalog tableCatalog) {
    Catalog catalog = Mockito.mock(Catalog.class);
    GravitinoLanceNamespaceWrapper wrapper = Mockito.mock(GravitinoLanceNamespaceWrapper.class);
    Mockito.when(wrapper.loadAndValidateLakehouseCatalog(Mockito.anyString())).thenReturn(catalog);
    Mockito.when(wrapper.asTableCatalog(catalog)).thenReturn(tableCatalog);
    return new GravitinoLanceTableOperations(wrapper);
  }
}
