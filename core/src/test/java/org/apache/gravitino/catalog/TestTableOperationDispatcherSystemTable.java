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
package org.apache.gravitino.catalog;

import static org.apache.gravitino.Entity.EntityType.TABLE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.BasePropertiesMetadata;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.connector.SupportsSystemTable;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.ThrowableFunction;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@link TableOperationDispatcher} loads and checks catalog system tables without
 * importing them as separate {@link TableEntity} records in {@link EntityStore}, and marks them
 * explicitly as virtual rather than imported.
 */
public class TestTableOperationDispatcherSystemTable {

  private static final String METALAKE = "metalake";
  private static final String CATALOG = "paimon_cat";
  private static final String SCHEMA = "db";

  private EntityStore entityStore;
  private SystemTableCatalogOps systemTableOps;
  private TableOperationDispatcher dispatcher;

  private interface SystemTableCatalogOps
      extends CatalogOperations, TableCatalog, SupportsSystemTable, HasPropertyMetadata {}

  @SuppressWarnings("unchecked")
  @BeforeEach
  public void setUp() throws Exception {
    CatalogManager catalogManager = mock(CatalogManager.class);
    entityStore = mock(EntityStore.class);
    IdGenerator idGenerator = mock(IdGenerator.class);
    SchemaDispatcher schemaDispatcher = mock(SchemaDispatcher.class);
    SecretManager secretManager = mock(SecretManager.class);

    systemTableOps = mock(SystemTableCatalogOps.class);
    BaseCatalog<?> baseCatalog = mock(BaseCatalog.class);
    when(baseCatalog.ops()).thenReturn(systemTableOps);
    when(baseCatalog.asTableCatalog()).thenReturn((TableCatalog) systemTableOps);
    when(baseCatalog.capability()).thenReturn(Capability.DEFAULT);

    PropertiesMetadata tablePropsMeta =
        new BasePropertiesMetadata() {
          @Override
          protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
            return Map.of();
          }
        };
    when(baseCatalog.tablePropertiesMetadata()).thenReturn(tablePropsMeta);

    CatalogManager.CatalogWrapper wrapper = mock(CatalogManager.CatalogWrapper.class);
    when(wrapper.doWithCatalog(any()))
        .thenAnswer(
            inv ->
                ((ThrowableFunction<BaseCatalog<?>, Object>) inv.getArgument(0))
                    .apply(baseCatalog));
    when(wrapper.doWithTableOps(any()))
        .thenAnswer(
            inv ->
                ((ThrowableFunction<TableCatalog, Object>) inv.getArgument(0))
                    .apply((TableCatalog) systemTableOps));
    when(wrapper.doWithPropertiesMeta(any()))
        .thenAnswer(
            inv ->
                ((ThrowableFunction<BaseCatalog<?>, Object>) inv.getArgument(0))
                    .apply(baseCatalog));
    when(wrapper.detachConnectorResult(any())).thenAnswer(inv -> inv.getArgument(0));
    doAnswer(
            inv ->
                ((ThrowableFunction<CatalogManager.CatalogWrapper, Object>) inv.getArgument(1))
                    .apply(wrapper))
        .when(catalogManager)
        .doWithCatalogWrapper(any(), any());
    doAnswer(
            inv ->
                ((ThrowableFunction<BaseCatalog<?>, Object>) inv.getArgument(1)).apply(baseCatalog))
        .when(catalogManager)
        .doWithCatalog(any(), any());

    when(((SupportsSystemTable) systemTableOps).resolveBaseTable(any()))
        .thenAnswer(
            inv -> {
              NameIdentifier ident = inv.getArgument(0);
              int idx = ident.name().indexOf('$');
              if (idx > 0) {
                return Optional.of(
                    NameIdentifier.of(ident.namespace(), ident.name().substring(0, idx)));
              }
              return Optional.empty();
            });

    dispatcher =
        new TableOperationDispatcher(
            catalogManager, entityStore, idGenerator, () -> schemaDispatcher, secretManager);
    GravitinoEnv env = GravitinoEnv.getInstance();
    if (env.lockManager() == null) {
      FieldUtils.writeField(env, "lockManager", new LockManager(new Config(false) {}), true);
    }
  }

  @Test
  public void testLoadSystemTableWithInheritedStringIdentifierIsVirtualAndNotImported()
      throws Exception {
    NameIdentifier sysIdent = NameIdentifier.of(METALAKE, CATALOG, SCHEMA, "g1$ro");
    Table mockSysTable = mock(Table.class);
    when(mockSysTable.name()).thenReturn("g1$ro");
    when(mockSysTable.columns())
        .thenReturn(new Column[] {Column.of("id", Types.IntegerType.get())});
    Map<String, String> props =
        StringIdentifier.newPropertiesWithId(StringIdentifier.fromId(100L), Map.of("k", "v"));
    when(mockSysTable.properties()).thenReturn(props);
    when(mockSysTable.auditInfo()).thenReturn(AuditInfo.EMPTY);
    when(((TableCatalog) systemTableOps).loadTable(sysIdent)).thenReturn(mockSysTable);

    Table loaded = dispatcher.loadTable(sysIdent);

    Assertions.assertEquals("g1$ro", loaded.name());
    Assertions.assertEquals("v", loaded.properties().get("k"));
    Assertions.assertFalse(loaded.properties().containsKey(StringIdentifier.ID_KEY));
    EntityCombinedTable combined = Assertions.assertInstanceOf(EntityCombinedTable.class, loaded);
    Assertions.assertTrue(combined.virtual());
    Assertions.assertFalse(combined.imported());
    Assertions.assertNull(combined.tableFromGravitino());
    verify(entityStore, never()).put(any(TableEntity.class), anyBoolean());
    verify(entityStore, never()).get(sysIdent, TABLE, TableEntity.class);
  }

  @Test
  public void testTableExistsAndImportTableForSystemTableNeverTouchEntityStore() throws Exception {
    NameIdentifier existingSys = NameIdentifier.of(METALAKE, CATALOG, SCHEMA, "g1$audit_log");
    NameIdentifier missingSys = NameIdentifier.of(METALAKE, CATALOG, SCHEMA, "missing$files");
    Table mockSysTable = mock(Table.class);
    when(mockSysTable.name()).thenReturn("g1$audit_log");
    when(mockSysTable.columns())
        .thenReturn(new Column[] {Column.of("id", Types.IntegerType.get())});
    when(mockSysTable.properties()).thenReturn(Map.of());
    when(mockSysTable.auditInfo()).thenReturn(AuditInfo.EMPTY);
    when(((TableCatalog) systemTableOps).loadTable(existingSys)).thenReturn(mockSysTable);
    when(((TableCatalog) systemTableOps).loadTable(missingSys))
        .thenThrow(new NoSuchTableException("Table does not exist"));

    Assertions.assertTrue(dispatcher.tableExists(existingSys));
    Assertions.assertFalse(dispatcher.tableExists(missingSys));
    Table imported = dispatcher.importTable(existingSys, AuditInfo.EMPTY);
    Assertions.assertEquals("g1$audit_log", imported.name());
    EntityCombinedTable combined = Assertions.assertInstanceOf(EntityCombinedTable.class, imported);
    Assertions.assertTrue(combined.virtual());
    Assertions.assertFalse(combined.imported());

    verify(entityStore, never()).put(any(TableEntity.class), anyBoolean());
    verify(entityStore, never()).get(any(), any(), any());
  }
}
