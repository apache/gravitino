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
package org.apache.gravitino.flink.connector.hive;

import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.Map;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.CatalogView;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Dialects;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.types.Types;
import org.apache.hadoop.hive.conf.HiveConf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public abstract class TestGravitinoHiveCatalog {

  private static final ObjectPath VIEW_PATH = new ObjectPath("db", "v");
  private static final String ORIGINAL = "SELECT id, value FROM db.src";
  private static final String EXPANDED = "SELECT `src`.`id`, `src`.`value` FROM `db`.`src`";

  protected abstract CatalogCompat catalogCompat();

  @Test
  void testHiveViewKeepsOriginalAndExpandedQueries() throws Exception {
    TestableGravitinoHiveCatalog catalog = viewCatalog(sql(Dialects.HIVE, ORIGINAL));
    Mockito.when(catalog.realCatalog().getTable(VIEW_PATH))
        .thenReturn(nativeView(ORIGINAL, EXPANDED));

    CatalogView result = (CatalogView) catalog.getTable(VIEW_PATH);
    Assertions.assertEquals(ORIGINAL, result.getOriginalQuery());
    Assertions.assertEquals(EXPANDED, result.getExpandedQuery());
    Assertions.assertEquals(2, result.getUnresolvedSchema().getColumns().size());
    Assertions.assertEquals("Gravitino comment", result.getComment());
    Assertions.assertEquals(Collections.singletonMap("key", "value"), result.getOptions());
  }

  @Test
  void testFlinkDialectSkipsNativeLookup() throws Exception {
    TestableGravitinoHiveCatalog catalog =
        viewCatalog(sql(Dialects.HIVE, ORIGINAL), sql(Dialects.FLINK, EXPANDED));
    CatalogView result = (CatalogView) catalog.getTable(VIEW_PATH);
    Assertions.assertEquals(EXPANDED, result.getOriginalQuery());
    Assertions.assertEquals(EXPANDED, result.getExpandedQuery());
    Mockito.verifyNoInteractions(catalog.realCatalog());
  }

  @Test
  void testForbiddenViewSkipsNativeLookup() throws Exception {
    TestableGravitinoHiveCatalog catalog = viewCatalog(sql(Dialects.HIVE, ORIGINAL));
    ForbiddenException denied = new ForbiddenException("denied");
    Mockito.when(catalog.catalog().asViewCatalog().loadView(Mockito.any())).thenThrow(denied);

    CatalogException failure =
        Assertions.assertThrows(CatalogException.class, () -> catalog.getTable(VIEW_PATH));
    Assertions.assertSame(denied, failure.getCause());
    Mockito.verifyNoInteractions(catalog.realCatalog());
  }

  @Test
  void testMissingOrStaleExpandedQueryKeepsGravitinoQuery() throws Exception {
    TestableGravitinoHiveCatalog catalog = viewCatalog(sql(Dialects.HIVE, ORIGINAL));
    Mockito.when(catalog.realCatalog().getTable(VIEW_PATH)).thenReturn(nativeView(ORIGINAL, "  "));
    assertOriginalQuery(catalog);

    Mockito.when(catalog.realCatalog().getTable(VIEW_PATH))
        .thenReturn(nativeView("SELECT id FROM db.other", EXPANDED));
    assertOriginalQuery(catalog);

    Mockito.when(catalog.realCatalog().getTable(VIEW_PATH))
        .thenReturn(Mockito.mock(CatalogTable.class));
    assertOriginalQuery(catalog);
  }

  @Test
  void testUnavailableHiveMetadataKeepsGravitinoQuery() throws Exception {
    TestableGravitinoHiveCatalog catalog = viewCatalog(sql(Dialects.HIVE, ORIGINAL));
    Mockito.when(catalog.realCatalog().getTable(VIEW_PATH))
        .thenThrow(new TableNotExistException("test", VIEW_PATH))
        .thenThrow(new CatalogException("HMS unavailable"));
    assertOriginalQuery(catalog);
    assertOriginalQuery(catalog);
  }

  @Test
  public void testGetTableThrowsCatalogExceptionWhenForbidden() throws Exception {
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ForbiddenException forbiddenException = new ForbiddenException("denied");
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);
    Mockito.when(tableCatalog.loadTable(Mockito.any())).thenThrow(forbiddenException);
    TestableGravitinoHiveCatalog catalog =
        new TestableGravitinoHiveCatalog(catalogCompat(), gravitinoCatalog);

    CatalogException catalogException =
        Assertions.assertThrows(
            CatalogException.class, () -> catalog.getTable(new ObjectPath("db", "tbl")));

    Assertions.assertSame(forbiddenException, catalogException.getCause());
  }

  @Test
  public void testGetTableThrowsTableNotExistWhenSchemaDoesNotExist() {
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);
    Mockito.when(gravitinoCatalog.asViewCatalog()).thenReturn(viewCatalog);
    Mockito.when(tableCatalog.loadTable(Mockito.any()))
        .thenThrow(new NoSuchSchemaException("schema does not exist"));
    Mockito.when(viewCatalog.loadView(Mockito.any()))
        .thenThrow(new NoSuchSchemaException("schema does not exist"));
    TestableGravitinoHiveCatalog catalog =
        new TestableGravitinoHiveCatalog(catalogCompat(), gravitinoCatalog);
    Assertions.assertThrows(
        TableNotExistException.class, () -> catalog.getTable(new ObjectPath("db", "tbl")));
  }

  @Test
  public void testGenericTableAlterSkipsCallWhenNoChanges() throws Exception {
    // Existing table and the resolved new table describe the same state (same properties, same
    // comment), so no TableChange is produced. The connector must not forward an empty update
    // list to Gravitino, which would fail server-side with "updates must not be empty".
    Map<String, String> sameProperties =
        ImmutableMap.of("flink.connector", "kafka", "is_generic", "true");

    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);

    Table existingTable = Mockito.mock(Table.class);
    Mockito.when(existingTable.properties()).thenReturn(sameProperties);
    Mockito.when(existingTable.comment()).thenReturn("same comment");

    ResolvedCatalogTable newTable = resolvedTable("same comment");

    TestableGravitinoHiveCatalog catalog =
        new TestableGravitinoHiveCatalog(catalogCompat(), gravitinoCatalog, sameProperties);

    catalog.applyGenericTableAlter(new ObjectPath("db", "tbl"), existingTable, newTable);

    // The alter call is skipped entirely because there is nothing to change.
    Mockito.verify(tableCatalog, Mockito.never()).alterTable(Mockito.any(), Mockito.any());
  }

  @Test
  public void testGenericTableAlterCallsAlterWhenPropertiesChange() throws Exception {
    // The resolved new table changes a property, so the connector must forward the update.
    Map<String, String> currentProperties =
        ImmutableMap.of("flink.connector", "kafka", "is_generic", "true");
    Map<String, String> updatedProperties =
        ImmutableMap.of(
            "flink.connector", "kafka", "flink.topic", "new-topic", "is_generic", "true");

    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);

    Table existingTable = Mockito.mock(Table.class);
    Mockito.when(existingTable.properties()).thenReturn(currentProperties);
    Mockito.when(existingTable.comment()).thenReturn("comment");

    ResolvedCatalogTable newTable = resolvedTable("comment");

    TestableGravitinoHiveCatalog catalog =
        new TestableGravitinoHiveCatalog(catalogCompat(), gravitinoCatalog, updatedProperties);

    catalog.applyGenericTableAlter(new ObjectPath("db", "tbl"), existingTable, newTable);

    // A real change was present, so the alter call is forwarded to Gravitino.
    Mockito.verify(tableCatalog, Mockito.times(1)).alterTable(Mockito.any(), Mockito.any());
  }

  private static void assertOriginalQuery(TestableGravitinoHiveCatalog catalog) throws Exception {
    CatalogView result = (CatalogView) catalog.getTable(VIEW_PATH);
    Assertions.assertEquals(ORIGINAL, result.getOriginalQuery());
    Assertions.assertEquals(ORIGINAL, result.getExpandedQuery());
  }

  private TestableGravitinoHiveCatalog viewCatalog(Representation... representations) {
    Catalog catalog = Mockito.mock(Catalog.class);
    TableCatalog tables = Mockito.mock(TableCatalog.class);
    ViewCatalog views = Mockito.mock(ViewCatalog.class);
    Mockito.when(catalog.asTableCatalog()).thenReturn(tables);
    Mockito.when(catalog.asViewCatalog()).thenReturn(views);
    Mockito.when(tables.loadTable(Mockito.any())).thenThrow(new NoSuchTableException("view"));
    View view = Mockito.mock(View.class, Mockito.CALLS_REAL_METHODS);
    Mockito.when(view.representations()).thenReturn(representations);
    Mockito.when(view.columns())
        .thenReturn(
            new Column[] {
              Column.of("id", Types.LongType.get(), null),
              Column.of("value", Types.StringType.get(), null)
            });
    Mockito.when(view.comment()).thenReturn("Gravitino comment");
    Mockito.when(view.properties()).thenReturn(Collections.singletonMap("key", "value"));
    Mockito.when(views.loadView(Mockito.any())).thenReturn(view);
    return new TestableGravitinoHiveCatalog(catalogCompat(), catalog);
  }

  private static SQLRepresentation sql(String dialect, String query) {
    return SQLRepresentation.builder().withDialect(dialect).withSql(query).build();
  }

  private static CatalogView nativeView(String original, String expanded) {
    return CatalogView.of(
        Schema.newBuilder().build(), "HMS", original, expanded, Collections.emptyMap());
  }

  @SuppressWarnings("deprecation")
  private ResolvedCatalogTable resolvedTable(String comment) {
    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
    CatalogTable table =
        catalogCompat()
            .createCatalogTable(schema, comment, Collections.emptyList(), Collections.emptyMap());
    ResolvedSchema resolvedSchema =
        new ResolvedSchema(
            Collections.singletonList(
                org.apache.flink.table.catalog.Column.physical("id", DataTypes.INT())),
            Collections.emptyList(),
            null);
    return new ResolvedCatalogTable(table, resolvedSchema);
  }

  private static class TestableGravitinoHiveCatalog extends GravitinoHiveCatalog {
    private final AbstractCatalog nativeCatalog = Mockito.mock(AbstractCatalog.class);
    private final CatalogCompat catalogCompat;
    private final Catalog gravitinoCatalog;
    private final Map<String, String> genericTableProperties;

    TestableGravitinoHiveCatalog(CatalogCompat catalogCompat, Catalog gravitinoCatalog) {
      this(catalogCompat, gravitinoCatalog, Collections.emptyMap());
    }

    TestableGravitinoHiveCatalog(
        CatalogCompat catalogCompat,
        Catalog gravitinoCatalog,
        Map<String, String> genericTableProperties) {
      super(
          "test",
          "default",
          Collections.emptyMap(),
          Mockito.mock(SchemaAndTablePropertiesConverter.class),
          Mockito.mock(PartitionConverter.class),
          hiveConf(),
          null);
      this.catalogCompat = catalogCompat;
      this.gravitinoCatalog = gravitinoCatalog;
      this.genericTableProperties = genericTableProperties;
    }

    @Override
    protected CatalogCompat catalogCompat() {
      return catalogCompat;
    }

    @Override
    protected AbstractCatalog realCatalog() {
      return nativeCatalog;
    }

    @Override
    protected Catalog catalog() {
      return gravitinoCatalog;
    }

    @Override
    protected Map<String, String> toGravitinoGenericTableProperties(ResolvedCatalogTable table) {
      return genericTableProperties;
    }

    private static HiveConf hiveConf() {
      HiveConf hiveConf = new HiveConf();
      hiveConf.set("hive.metastore.uris", "thrift://localhost:9083");
      return hiveConf;
    }
  }
}
