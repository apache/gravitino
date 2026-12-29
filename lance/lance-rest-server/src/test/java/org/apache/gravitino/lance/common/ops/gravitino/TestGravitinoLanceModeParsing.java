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

import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_CREATION_MODE;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_LOCATION;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_STORAGE_OPTIONS_PREFIX;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_DECLARED;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_FORMAT;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_REGISTER;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_VERSION;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.namespace.errors.InvalidInputException;
import org.lance.namespace.model.CreateTableResponse;
import org.lance.namespace.model.DescribeTableResponse;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

class TestGravitinoLanceModeParsing {

  private enum TestMode {
    CREATE,
    EXIST_OK
  }

  @Test
  void testNormalizeTokenPreservesSpecialCharacters() {
    Assertions.assertEquals("CREATE", CommonUtil.normalizeToken(" create "));
    Assertions.assertEquals("EXIST_OK", CommonUtil.normalizeToken("exist_ok"));
    Assertions.assertEquals("OVERWRITE", CommonUtil.normalizeToken(" OverWrite "));
    Assertions.assertEquals("#CREATE$", CommonUtil.normalizeToken("#create$"));
  }

  @Test
  void testNormalizeTokenMapsPascalCaseExistOk() {
    Assertions.assertEquals("EXIST_OK", CommonUtil.normalizeToken("ExistOk"));
    Assertions.assertEquals("EXIST_OK", CommonUtil.normalizeToken(" ExistOk "));
    Assertions.assertEquals("EXIST_OK", CommonUtil.normalizeToken("existOk"));
    Assertions.assertEquals("EXIST_OK", CommonUtil.normalizeToken("EXISTOK"));
  }

  @Test
  void testParseEnumTokenRejectsMalformedValues() {
    Assertions.assertEquals(
        TestMode.EXIST_OK,
        CommonUtil.parseEnumToken(TestMode.class, "exist_ok", "Unknown mode: ", "table"));
    Assertions.assertEquals(
        TestMode.EXIST_OK,
        CommonUtil.parseEnumToken(TestMode.class, "ExistOk", "Unknown mode: ", "table"));

    InvalidInputException exception =
        Assertions.assertThrows(
            InvalidInputException.class,
            () -> CommonUtil.parseEnumToken(TestMode.class, "#create$", "Unknown mode: ", "table"));
    Assertions.assertTrue(exception.getMessage().contains("Unknown mode: #create$"));
  }

  @Test
  void testNamespaceModeRejectsMalformedValues() {
    GravitinoLanceNameSpaceOperations operations =
        new GravitinoLanceNameSpaceOperations(Mockito.mock(GravitinoLanceNamespaceWrapper.class));
    String delimiter = Pattern.quote(".");

    InvalidInputException createException =
        Assertions.assertThrows(
            InvalidInputException.class,
            () -> operations.createNamespace("catalog", delimiter, "#create$", Map.of()));
    Assertions.assertTrue(
        createException.getMessage().contains("Unknown create namespace mode: #create$"));

    InvalidInputException dropModeException =
        Assertions.assertThrows(
            InvalidInputException.class,
            () -> operations.dropNamespace("catalog", delimiter, "#fail$", "restrict"));
    Assertions.assertTrue(
        dropModeException.getMessage().contains("Unknown drop namespace mode: #fail$"));

    InvalidInputException dropBehaviorException =
        Assertions.assertThrows(
            InvalidInputException.class,
            () -> operations.dropNamespace("catalog", delimiter, "fail", "#cascade$"));
    Assertions.assertTrue(
        dropBehaviorException.getMessage().contains("Unknown drop namespace behavior: #cascade$"));
  }

  @Test
  void testCreateTableModeNormalizesCase() {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Table table = Mockito.mock(Table.class);
    when(table.properties()).thenReturn(Map.of());
    when(tableCatalog.createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), anyMap()))
        .thenReturn(table);
    GravitinoLanceTableOperations operations = newTableOperations(tableCatalog);

    operations.createTable("catalog.schema.table", " exist_ok ", ".", null, Map.of(), null);
    operations.createTable("catalog.schema.table", "ExistOk", ".", null, Map.of(), null);

    ArgumentCaptor<Map<String, String>> propertiesCaptor = propertiesCaptor();
    Mockito.verify(tableCatalog, Mockito.times(2))
        .createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), propertiesCaptor.capture());
    Assertions.assertEquals(
        "EXIST_OK", propertiesCaptor.getAllValues().get(0).get(LANCE_CREATION_MODE));
    Assertions.assertEquals(
        "EXIST_OK", propertiesCaptor.getAllValues().get(1).get(LANCE_CREATION_MODE));
  }

  @Test
  void testCreateTableModeRejectsMalformedValues() {
    GravitinoLanceTableOperations operations = newTableOperations(Mockito.mock(TableCatalog.class));

    InvalidInputException exception =
        Assertions.assertThrows(
            InvalidInputException.class,
            () ->
                operations.createTable(
                    "catalog.schema.table", "#create$", ".", null, Map.of(), null));
    Assertions.assertTrue(exception.getMessage().contains("Unknown create table mode: #create$"));
  }

  @Test
  void testRegisterModeMapsRegisterToCreate() {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Table table = Mockito.mock(Table.class);
    when(table.properties()).thenReturn(Map.of(LANCE_LOCATION, "/tmp/table"));
    when(tableCatalog.createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), anyMap()))
        .thenReturn(table);
    GravitinoLanceTableOperations operations = newTableOperations(tableCatalog);

    operations.registerTable(
        "catalog.schema.table", " register ", ".", Map.of(LANCE_LOCATION, "/tmp/table"));

    ArgumentCaptor<Map<String, String>> propertiesCaptor = propertiesCaptor();
    Mockito.verify(tableCatalog)
        .createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), propertiesCaptor.capture());
    Assertions.assertEquals("CREATE", propertiesCaptor.getValue().get(LANCE_CREATION_MODE));
  }

  @Test
  void testRegisterModeRejectsMalformedValues() {
    GravitinoLanceTableOperations operations = newTableOperations(Mockito.mock(TableCatalog.class));

    InvalidInputException exception =
        Assertions.assertThrows(
            InvalidInputException.class,
            () ->
                operations.registerTable(
                    "catalog.schema.table",
                    "#register$",
                    ".",
                    Map.of(LANCE_LOCATION, "/tmp/table")));
    Assertions.assertTrue(
        exception.getMessage().contains("Unknown register table mode: #register$"));
  }

  @Test
  void testClientPropertyCannotOverrideAuthorizedMode() {
    // The REST interceptor authorizes an overwrite from the request mode alone. A caller-supplied
    // lance.creation-mode table property must therefore never reach the catalog in place of that
    // mode, or CREATE_TABLE plus a property would be enough to replace an existing table.
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Table table = Mockito.mock(Table.class);
    when(table.properties()).thenReturn(Map.of(LANCE_LOCATION, "/tmp/table"));
    when(tableCatalog.createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), anyMap()))
        .thenReturn(table);
    GravitinoLanceTableOperations operations = newTableOperations(tableCatalog);
    Map<String, String> smuggled = Map.of(LANCE_CREATION_MODE, "OVERWRITE");

    operations.createTable("catalog.schema.table", "create", ".", null, smuggled, null);
    operations.declareTable("catalog.schema.table", ".", null, smuggled);
    operations.registerTable(
        "catalog.schema.table",
        "create",
        ".",
        Map.of(LANCE_LOCATION, "/tmp/table", LANCE_CREATION_MODE, "OVERWRITE"));

    ArgumentCaptor<Map<String, String>> propertiesCaptor = propertiesCaptor();
    Mockito.verify(tableCatalog, Mockito.times(3))
        .createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), propertiesCaptor.capture());
    for (Map<String, String> properties : propertiesCaptor.getAllValues()) {
      Assertions.assertEquals("CREATE", properties.get(LANCE_CREATION_MODE));
    }
  }

  @Test
  void testCreateAndDeclareCannotRequestRegistration() {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Table table = Mockito.mock(Table.class);
    when(table.properties()).thenReturn(Map.of(LANCE_LOCATION, "/tmp/table"));
    when(tableCatalog.createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), anyMap()))
        .thenReturn(table);
    GravitinoLanceTableOperations operations = newTableOperations(tableCatalog);
    Map<String, String> properties = Map.of(LANCE_TABLE_REGISTER, "true");

    operations.createTable("catalog.schema.table", "create", ".", null, properties, null);
    operations.declareTable("catalog.schema.table", ".", null, properties);

    ArgumentCaptor<Map<String, String>> captor = propertiesCaptor();
    Mockito.verify(tableCatalog, Mockito.times(2))
        .createTable(any(NameIdentifier.class), any(Column[].class), isNull(), captor.capture());
    for (Map<String, String> captured : captor.getAllValues()) {
      Assertions.assertFalse(captured.containsKey(LANCE_TABLE_REGISTER));
    }
  }

  @Test
  void testCreateTableReturnsPropertiesAndStorageOptions() {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Table table = Mockito.mock(Table.class);
    when(table.properties())
        .thenReturn(
            Map.of(
                "custom-key",
                "custom-value",
                LANCE_LOCATION,
                "/tmp/table",
                LANCE_TABLE_VERSION,
                "5",
                LANCE_STORAGE_OPTIONS_PREFIX + "region",
                "us-west-2"));
    when(tableCatalog.createTable(
            any(NameIdentifier.class), any(Column[].class), isNull(), anyMap()))
        .thenReturn(table);
    GravitinoLanceTableOperations operations = newTableOperations(tableCatalog);

    CreateTableResponse response =
        operations.createTable("catalog.schema.table", "create", ".", null, Map.of(), null);

    Assertions.assertEquals("/tmp/table", response.getLocation());
    Assertions.assertEquals(5L, response.getVersion());
    Assertions.assertEquals("custom-value", response.getProperties().get("custom-key"));
    Assertions.assertEquals("us-west-2", response.getStorageOptions().get("region"));
  }

  @Test
  void testDescribeTableReturnsDeclaredStateWhenRequested() {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Table table = Mockito.mock(Table.class);
    when(table.properties())
        .thenReturn(
            Map.of(
                LANCE_LOCATION,
                "/tmp/table",
                Table.PROPERTY_TABLE_FORMAT,
                LANCE_TABLE_FORMAT,
                LANCE_TABLE_DECLARED,
                "true",
                LANCE_STORAGE_OPTIONS_PREFIX + "region",
                "us-west-2"));
    when(table.columns()).thenReturn(new Column[0]);
    when(tableCatalog.loadTable(any(NameIdentifier.class))).thenReturn(table);
    GravitinoLanceTableOperations operations = newTableOperations(tableCatalog);

    DescribeTableResponse response =
        operations.describeTable("catalog.schema.table", ".", Optional.empty(), true, true);

    Assertions.assertEquals(Boolean.TRUE, response.getIsOnlyDeclared());
    Assertions.assertEquals(Boolean.FALSE, response.getManagedVersioning());
    Assertions.assertEquals("true", response.getProperties().get(LANCE_TABLE_DECLARED));
    Assertions.assertEquals("us-west-2", response.getStorageOptions().get("region"));
  }

  private static GravitinoLanceTableOperations newTableOperations(TableCatalog tableCatalog) {
    GravitinoLanceNamespaceWrapper namespaceWrapper =
        Mockito.mock(GravitinoLanceNamespaceWrapper.class);
    Catalog catalog = Mockito.mock(Catalog.class);
    when(catalog.name()).thenReturn("catalog");
    when(catalog.properties()).thenReturn(Map.of());
    when(namespaceWrapper.loadAndValidateLakehouseCatalog("catalog")).thenReturn(catalog);
    when(namespaceWrapper.propsWithSecrets(catalog)).thenReturn(Map.of());
    when(namespaceWrapper.asTableCatalog(catalog)).thenReturn(tableCatalog);
    return new GravitinoLanceTableOperations(namespaceWrapper);
  }

  @SuppressWarnings("unchecked")
  private static ArgumentCaptor<Map<String, String>> propertiesCaptor() {
    return ArgumentCaptor.forClass(Map.class);
  }
}
