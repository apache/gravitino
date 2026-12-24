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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.EntityCombinedTable;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.dto.semantic.SemanticModelSourceCheckDTO;
import org.apache.gravitino.dto.semantic.SemanticModelSourceCheckDTO.Status;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.ConnectionFailedException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelSource;
import org.apache.gravitino.semantic.SemanticModelSourceBindings;
import org.apache.gravitino.server.authorization.PassThroughAuthorizer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests the comparison of saved source identities with current source resolution. */
public class TestSemanticModelSourceCheck {
  private static final NameIdentifier ORDERS = NameIdentifier.of("catalog", "schema", "orders");
  private static final NameIdentifier RENAMED = NameIdentifier.of("catalog", "schema", "orders_v2");
  private static final long SAVED_ID = 101L;

  private final TableDispatcher tables = mock(TableDispatcher.class);
  private final ViewDispatcher views = mock(ViewDispatcher.class);
  private GravitinoAuthorizer authorizer = new PassThroughAuthorizer();
  private NameIdentifier storedName = ORDERS;
  private final SemanticModelSourceValidator validator =
      new SemanticModelSourceValidator(
          tables,
          views,
          () -> authorizer,
          ident -> EnumSet.of(EntityType.TABLE, EntityType.VIEW),
          (type, id) -> storedName);

  @BeforeEach
  void noSources() {
    when(tables.loadTable(any())).thenThrow(new NoSuchTableException("missing"));
    when(views.loadView(any())).thenThrow(new NoSuchViewException("missing"));
  }

  @Test
  void testMatchRequiresTheCatalogObjectToCarryTheSavedIdentity() {
    register(ORDERS, SAVED_ID, SAVED_ID);
    assertCheck(result(Status.MATCH, null));

    // An external drop and recreate keeps the stored entity, so the name alone proves nothing.
    register(ORDERS, SAVED_ID, null);
    assertCheck(result(Status.UNKNOWN, null));
    register(ORDERS, SAVED_ID, 999L);
    assertCheck(result(Status.UNKNOWN, null));
  }

  @Test
  void testDeletedSourceIsMissing() {
    storedName = null;
    assertCheck(result(Status.MISSING, null));
  }

  @Test
  void testSameNameRecreationIsReplaced() {
    storedName = null;
    register(ORDERS, 202L, 202L);
    assertCheck(result(Status.REPLACED, null));
  }

  @Test
  void testRenameReportsTheNewName() {
    storedName = RENAMED;
    register(RENAMED, SAVED_ID, SAVED_ID);
    assertCheck(result(Status.MISSING, RENAMED));

    register(ORDERS, 202L, 202L);
    assertCheck(result(Status.REPLACED, RENAMED));
  }

  @Test
  void testUnverifiedRenameIsNotReported() {
    storedName = RENAMED;
    assertCheck(result(Status.MISSING, null));
    register(RENAMED, SAVED_ID, null);
    assertCheck(result(Status.MISSING, null));
  }

  @Test
  void testInaccessibleSourceIsUnknownWhetherOrNotItExists() {
    authorizer = mock(GravitinoAuthorizer.class);
    storedName = RENAMED;
    assertCheck(result(Status.UNKNOWN, null));
    register(ORDERS, 202L, 202L);
    register(RENAMED, SAVED_ID, SAVED_ID);
    assertCheck(result(Status.UNKNOWN, null));
    verifyNoInteractions(tables, views);
  }

  @Test
  void testRenameIsReportedOnlyWhenTheNewNameIsAccessible() {
    // The caller holds a grant on the object itself, which follows the table across the rename.
    authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(any(), anyString(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              Privilege.Name privilege = invocation.getArgument(3);
              return privilege == Privilege.Name.USE_CATALOG
                  || privilege == Privilege.Name.USE_SCHEMA
                  || (privilege == Privilege.Name.SELECT_TABLE
                      && object.name().equals(RENAMED.name()));
            });
    storedName = RENAMED;
    register(RENAMED, SAVED_ID, SAVED_ID);
    assertCheck(result(Status.UNKNOWN, RENAMED));
  }

  @Test
  void testDatasetWithoutSavedBindingIsUnknown() {
    assertArrayEquals(
        new SemanticModelSourceCheckDTO[] {result(Status.UNKNOWN, null)},
        validator.check("metalake", bindings(List.of())));
    verifyNoInteractions(tables, views);
  }

  @Test
  void testConnectionFailureIsNotReportedAsMissing() {
    doThrow(new ConnectionFailedException("offline")).when(tables).loadTable(any());
    assertThrows(ConnectionFailedException.class, this::check);
  }

  @Test
  void testUnverifiableSourceDoesNotFailTheCheck() {
    // Thrown when an external table carries an identifier other than the stored one.
    doThrow(new UnsupportedOperationException("identity conflict")).when(tables).loadTable(any());
    assertCheck(result(Status.UNKNOWN, null));
    doThrow(new CatalogNotInUseException("disabled")).when(tables).loadTable(any());
    assertCheck(result(Status.UNKNOWN, null));
  }

  @Test
  void testStoredNameKeepsDotsInTheSourceName() {
    assertEquals(
        NameIdentifier.of("catalog", "schema", "orders.v2"),
        SemanticModelSourceValidator.parseStoredName("catalog.schema.orders.v2"));
  }

  @Test
  void testWireFormat() throws Exception {
    // The shared mapper writes enums in lower case unless the field says otherwise.
    assertEquals(
        "{\"name\":\"orders\",\"status\":\"MISSING\","
            + "\"currentSource\":{\"namespace\":[\"catalog\",\"schema\"],\"name\":\"orders_v2\"}}",
        JsonUtils.objectMapper().writeValueAsString(result(Status.MISSING, RENAMED)));
  }

  private void register(NameIdentifier source, long storedId, Long carriedId) {
    Table catalogTable = mock(Table.class);
    when(catalogTable.properties())
        .thenReturn(
            carriedId == null
                ? Map.of()
                : StringIdentifier.newPropertiesWithId(
                    StringIdentifier.fromId(carriedId), Map.of()));
    TableEntity entity = mock(TableEntity.class);
    when(entity.id()).thenReturn(storedId);
    EntityCombinedTable table = mock(EntityCombinedTable.class);
    when(table.tableFromGravitino()).thenReturn(entity);
    when(table.tableFromCatalog()).thenReturn(catalogTable);
    doReturn(table).when(tables).loadTable(full(source));
  }

  private static NameIdentifier full(NameIdentifier source) {
    return NameIdentifier.of(
        "metalake", source.namespace().level(0), source.namespace().level(1), source.name());
  }

  private SemanticModelSourceCheckDTO[] check() {
    return validator.check(
        "metalake",
        bindings(List.of(new SemanticModelSource("orders", EntityType.TABLE, SAVED_ID))));
  }

  private void assertCheck(SemanticModelSourceCheckDTO expected) {
    assertArrayEquals(new SemanticModelSourceCheckDTO[] {expected}, check());
  }

  private static SemanticModelSourceCheckDTO result(Status status, NameIdentifier currentSource) {
    return new SemanticModelSourceCheckDTO("orders", status, currentSource);
  }

  private static SemanticModelSourceBindings bindings(List<SemanticModelSource> sources) {
    SemanticModel model = mock(SemanticModel.class);
    when(model.definition())
        .thenReturn(
            SemanticModelDefinition.builder()
                .withDatasets(
                    new Dataset[] {Dataset.builder().withName("orders").withSource(ORDERS).build()})
                .build());
    return new SemanticModelSourceBindings(model, sources);
  }
}
