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
package org.apache.gravitino.flink.connector.catalog;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogDatabase;
import org.apache.flink.table.catalog.CatalogDatabaseImpl;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.CatalogView;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedCatalogView;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.catalog.WatermarkSpec;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.types.DataType;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.rel.Dialects;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.ViewChange;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Base test for {@link BaseCatalog}. Concrete Flink version modules extend this and supply their
 * own {@link CatalogCompat}, since some fixtures require a Flink-version-specific {@code
 * CatalogTable} constructor.
 */
public abstract class TestBaseCatalog {

  protected abstract CatalogCompat catalogCompat();

  @Test
  void testDefaultFlinkTypeConversion() {
    BaseCatalog catalog = new TestableBaseCatalog(null, null);
    Assertions.assertEquals(DataTypes.INT(), catalog.toFlinkType(Types.IntegerType.get()));
    Assertions.assertEquals(DataTypes.STRING(), catalog.toFlinkType(Types.StringType.get()));
    Assertions.assertEquals(
        DataTypes.DECIMAL(10, 2), catalog.toFlinkType(Types.DecimalType.of(10, 2)));
  }

  @Test
  void testSchemaUsesCatalogTypeConversion() {
    Type nativeType = Types.ExternalType.of("native_text");
    BaseCatalog catalog =
        new TestableBaseCatalog(null, null) {
          /** {@inheritDoc} */
          @Override
          protected DataType toFlinkType(Type type) {
            return type.equals(nativeType) ? DataTypes.STRING() : super.toFlinkType(type);
          }
        };
    org.apache.gravitino.rel.Column[] columns = {
      org.apache.gravitino.rel.Column.of("text", nativeType, "source comment"),
      org.apache.gravitino.rel.Column.of("required_text", nativeType, null, false, false, null),
      org.apache.gravitino.rel.Column.of("id", Types.IntegerType.get(), null)
    };
    Schema schema = catalog.buildSchemaFromColumns(columns).build();
    Schema.UnresolvedPhysicalColumn text =
        (Schema.UnresolvedPhysicalColumn) schema.getColumns().get(0);
    Schema.UnresolvedPhysicalColumn requiredText =
        (Schema.UnresolvedPhysicalColumn) schema.getColumns().get(1);
    Schema.UnresolvedPhysicalColumn id =
        (Schema.UnresolvedPhysicalColumn) schema.getColumns().get(2);
    Assertions.assertEquals("text", text.getName());
    Assertions.assertEquals(DataTypes.STRING(), text.getDataType());
    Assertions.assertEquals("source comment", text.getComment().orElseThrow());
    Assertions.assertEquals(DataTypes.STRING().notNull(), requiredText.getDataType());
    Assertions.assertEquals(DataTypes.INT(), id.getDataType());
    Assertions.assertEquals(nativeType, columns[0].dataType());
  }

  @Test
  public void testHiveSchemaChanges() {
    Map<String, String> currentProperties = ImmutableMap.of("key", "value", "key2", "value2");
    CatalogDatabase current = new CatalogDatabaseImpl(currentProperties, null);

    Map<String, String> newProperties = ImmutableMap.of("key2", "new-value2", "key3", "value3");
    CatalogDatabase updated = new CatalogDatabaseImpl(newProperties, null);

    SchemaChange[] schemaChange = BaseCatalog.getSchemaChange(current, updated);
    Assertions.assertEquals(3, schemaChange.length);
    Assertions.assertInstanceOf(SchemaChange.RemoveProperty.class, schemaChange[0]);
    Assertions.assertEquals("key", ((SchemaChange.RemoveProperty) schemaChange[0]).getProperty());

    Assertions.assertInstanceOf(SchemaChange.SetProperty.class, schemaChange[1]);
    Assertions.assertEquals("key3", ((SchemaChange.SetProperty) schemaChange[1]).getProperty());
    Assertions.assertEquals("value3", ((SchemaChange.SetProperty) schemaChange[1]).getValue());

    Assertions.assertInstanceOf(SchemaChange.SetProperty.class, schemaChange[2]);
    Assertions.assertEquals("key2", ((SchemaChange.SetProperty) schemaChange[2]).getProperty());
    Assertions.assertEquals("new-value2", ((SchemaChange.SetProperty) schemaChange[2]).getValue());
  }

  @Test
  public void testTableChanges() {
    List<TableChange> tableChanges =
        ImmutableList.of(
            TableChange.add(Column.physical("test", DataTypes.INT())),
            TableChange.modifyPhysicalColumnType(
                Column.physical("test", DataTypes.INT()), DataTypes.DOUBLE()),
            TableChange.modifyColumnName(Column.physical("test", DataTypes.INT()), "test2"),
            TableChange.dropColumn("aaa"),
            TableChange.modifyColumnComment(
                Column.physical("test", DataTypes.INT()), "new comment"),
            TableChange.modifyColumnPosition(
                Column.physical("test", DataTypes.INT()),
                TableChange.ColumnPosition.after("test2")),
            TableChange.modifyColumnPosition(
                Column.physical("test", DataTypes.INT()), TableChange.ColumnPosition.first()),
            TableChange.set("key", "value"),
            TableChange.reset("key"));

    List<org.apache.gravitino.rel.TableChange> expected =
        ImmutableList.of(
            org.apache.gravitino.rel.TableChange.addColumn(
                new String[] {"test"}, Types.IntegerType.get()),
            org.apache.gravitino.rel.TableChange.updateColumnType(
                new String[] {"test"}, Types.DoubleType.get()),
            org.apache.gravitino.rel.TableChange.renameColumn(new String[] {"test"}, "test2"),
            org.apache.gravitino.rel.TableChange.deleteColumn(new String[] {"aaa"}, true),
            org.apache.gravitino.rel.TableChange.updateColumnComment(
                new String[] {"test"}, "new comment"),
            org.apache.gravitino.rel.TableChange.updateColumnPosition(
                new String[] {"test"},
                org.apache.gravitino.rel.TableChange.ColumnPosition.after("test2")),
            org.apache.gravitino.rel.TableChange.updateColumnPosition(
                new String[] {"test"}, org.apache.gravitino.rel.TableChange.ColumnPosition.first()),
            org.apache.gravitino.rel.TableChange.setProperty("key", "value"),
            org.apache.gravitino.rel.TableChange.removeProperty("key"));

    BaseCatalog catalog = new TestableBaseCatalog(null, null);
    org.apache.gravitino.rel.TableChange[] gravitinoTableChanges =
        catalog.getGravitinoTableChanges(tableChanges);
    Assertions.assertArrayEquals(expected.toArray(), gravitinoTableChanges);
  }

  @Test
  public void testTableChangesWithoutColumnChange() {
    Schema schema = Schema.newBuilder().column("test", "INT").build();
    CatalogBaseTable table =
        catalogCompat()
            .createCatalogTable(
                schema,
                "test",
                ImmutableList.of(),
                ImmutableMap.of("key", "value", "key2", "value2"));
    CatalogBaseTable newTable =
        catalogCompat()
            .createCatalogTable(
                schema, "new comment", ImmutableList.of(), ImmutableMap.of("key", "new value"));
    org.apache.gravitino.rel.TableChange[] tableChanges =
        BaseCatalog.getGravitinoTableChanges(table, newTable);
    List<org.apache.gravitino.rel.TableChange> expected =
        ImmutableList.of(org.apache.gravitino.rel.TableChange.updateComment("new comment"));
    Assertions.assertArrayEquals(expected.toArray(), tableChanges);
  }

  @Test
  public void testToGravitinoDistributionDefaultsToNone() {
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), mockUnsupportedViewCatalog());

    Assertions.assertEquals(
        Distributions.NONE,
        catalog.toGravitinoDistribution(ImmutableMap.of("bucket-key", "id", "bucket", "4")));
    Assertions.assertEquals(
        Distributions.NONE, catalog.toGravitinoDistribution(Collections.emptyMap()));
    Assertions.assertEquals(Distributions.NONE, catalog.toGravitinoDistribution(null));
  }

  @Test
  public void testListViewsReturnsEmptyWhenViewCatalogUnsupported() throws Exception {
    Catalog gravitinoCatalog = mockUnsupportedViewCatalog();
    BaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog);

    List<String> views = catalog.listViews("db");

    Assertions.assertTrue(views.isEmpty());
  }

  @Test
  public void testListViewsDelegatesToViewCatalog() throws Exception {
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(viewCatalog.listViews(Namespace.of("db")))
        .thenReturn(
            new NameIdentifier[] {NameIdentifier.of("db", "v1"), NameIdentifier.of("db", "v2")});
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    Mockito.when(gravitinoCatalog.asViewCatalog()).thenReturn(viewCatalog);

    BaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog);

    List<String> views = catalog.listViews("db");

    Assertions.assertEquals(ImmutableList.of("v1", "v2"), views);
  }

  @Test
  public void testGetTableThrowsCatalogExceptionWhenForbidden() throws Exception {
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ForbiddenException forbiddenException = new ForbiddenException("denied");
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);
    Mockito.when(tableCatalog.loadTable(Mockito.any())).thenThrow(forbiddenException);
    BaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog);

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
    BaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog);
    Assertions.assertThrows(
        TableNotExistException.class, () -> catalog.getTable(new ObjectPath("db", "tbl")));
  }

  @Test
  public void testGetTableThrowsTableNotExistWhenViewAlsoMissing() {
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);
    Mockito.when(gravitinoCatalog.asViewCatalog()).thenReturn(viewCatalog);
    Mockito.when(tableCatalog.loadTable(Mockito.any()))
        .thenThrow(new NoSuchSchemaException("schema does not exist"));
    Mockito.when(viewCatalog.loadView(Mockito.any()))
        .thenThrow(new NoSuchViewException("view does not exist"));
    BaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog);
    Assertions.assertThrows(
        TableNotExistException.class, () -> catalog.getTable(new ObjectPath("db", "tbl")));
  }

  @Test
  public void testTableExistsThrowsCatalogExceptionWhenForbidden() throws Exception {
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ForbiddenException forbiddenException = new ForbiddenException("denied");
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);
    Mockito.when(tableCatalog.tableExists(Mockito.any())).thenThrow(forbiddenException);
    BaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog);

    CatalogException catalogException =
        Assertions.assertThrows(
            CatalogException.class, () -> catalog.tableExists(new ObjectPath("db", "tbl")));

    Assertions.assertSame(forbiddenException, catalogException.getCause());
  }

  @Test
  public void testDropTableDoesNotDropViewAfterTheTableIsDropped() throws Exception {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(tableCatalog.dropTable(NameIdentifier.of("db", "tbl"))).thenReturn(true);
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), catalogHandle(tableCatalog, viewCatalog));

    ObjectPath tablePath = new ObjectPath("db", "tbl");
    catalog.dropTable(tablePath, false);
    catalog.dropTable(tablePath, true);

    // Each drop of the table is one request; no request for a view of the same name follows.
    Mockito.verify(tableCatalog, Mockito.times(2)).dropTable(NameIdentifier.of("db", "tbl"));
    Mockito.verify(viewCatalog, Mockito.never()).dropView(Mockito.any());
    Assertions.assertEquals(ImmutableList.of(tablePath, tablePath), catalog.invalidatedTables);
  }

  @Test
  public void testDropTableSucceedsWhenDroppingAViewWouldFail() throws Exception {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(tableCatalog.dropTable(Mockito.any())).thenReturn(true);
    Mockito.when(viewCatalog.dropView(Mockito.any()))
        .thenThrow(new RuntimeException("the request to drop the view failed"));
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), catalogHandle(tableCatalog, viewCatalog));

    // The table is gone. A request to drop a view of its name that was sent and failed would
    // report the drop as failed and would leave the table in the native cache.
    ObjectPath tablePath = new ObjectPath("db", "tbl");
    catalog.dropTable(tablePath, false);
    catalog.dropTable(tablePath, true);

    Assertions.assertEquals(ImmutableList.of(tablePath, tablePath), catalog.invalidatedTables);
  }

  @Test
  public void testDropTableDropsAViewWhenNoTableIsDropped() throws Exception {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(viewCatalog.dropView(NameIdentifier.of("db", "v"))).thenReturn(true);
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), catalogHandle(tableCatalog, viewCatalog));

    // Flink sends DROP VIEW to Catalog.dropTable as well, so a view is dropped when no table was
    // dropped.
    catalog.dropTable(new ObjectPath("db", "v"), false);

    Mockito.verify(viewCatalog).dropView(NameIdentifier.of("db", "v"));
    Assertions.assertTrue(catalog.invalidatedTables.isEmpty());
  }

  @Test
  public void testDropTableDropsAViewWithIgnoreIfNotExists() throws Exception {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(viewCatalog.dropView(NameIdentifier.of("db", "v"))).thenReturn(true);
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), catalogHandle(tableCatalog, viewCatalog));

    // A view is dropped with ignoreIfNotExists set as well.
    catalog.dropTable(new ObjectPath("db", "v"), true);

    Mockito.verify(viewCatalog).dropView(NameIdentifier.of("db", "v"));
    Assertions.assertTrue(catalog.invalidatedTables.isEmpty());
  }

  @Test
  public void testDropTableFailsWhenDroppingAViewFails() throws Exception {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    RuntimeException failure = new RuntimeException("the request to drop the view failed");
    Mockito.when(viewCatalog.dropView(Mockito.any())).thenThrow(failure);
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), catalogHandle(tableCatalog, viewCatalog));

    // A failure of the request to drop the view is reported, with and without ignoreIfNotExists.
    CatalogException withoutIgnore =
        Assertions.assertThrows(
            CatalogException.class, () -> catalog.dropTable(new ObjectPath("db", "v"), false));
    CatalogException withIgnore =
        Assertions.assertThrows(
            CatalogException.class, () -> catalog.dropTable(new ObjectPath("db", "v"), true));

    Assertions.assertEquals(CatalogException.class, withoutIgnore.getClass());
    Assertions.assertEquals(CatalogException.class, withIgnore.getClass());
    Assertions.assertSame(failure, withoutIgnore.getCause());
    Assertions.assertSame(failure, withIgnore.getCause());
    Assertions.assertTrue(catalog.invalidatedTables.isEmpty());
  }

  @Test
  public void testDropTableWhenNeitherATableNorAViewExists() throws Exception {
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class),
            catalogHandle(Mockito.mock(TableCatalog.class), Mockito.mock(ViewCatalog.class)));

    Assertions.assertThrows(
        TableNotExistException.class, () -> catalog.dropTable(new ObjectPath("db", "t"), false));
    Assertions.assertDoesNotThrow(() -> catalog.dropTable(new ObjectPath("db", "t"), true));
    Assertions.assertTrue(catalog.invalidatedTables.isEmpty());
  }

  @Test
  public void testDropTableWhenTheCatalogDoesNotSupportViews() throws Exception {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);
    Mockito.when(gravitinoCatalog.asViewCatalog())
        .thenThrow(new UnsupportedOperationException("views not supported"));
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog);
    ObjectPath tablePath = new ObjectPath("db", "tbl");

    Mockito.when(tableCatalog.dropTable(Mockito.any())).thenReturn(true);
    catalog.dropTable(tablePath, false);
    Assertions.assertEquals(ImmutableList.of(tablePath), catalog.invalidatedTables);

    // Without views there is nothing else to drop.
    Mockito.when(tableCatalog.dropTable(Mockito.any())).thenReturn(false);
    Assertions.assertThrows(
        TableNotExistException.class, () -> catalog.dropTable(tablePath, false));
    Assertions.assertDoesNotThrow(() -> catalog.dropTable(tablePath, true));
    Assertions.assertEquals(ImmutableList.of(tablePath), catalog.invalidatedTables);
  }

  @Test
  public void testDropTableWhenDroppingAViewIsUnsupported() throws Exception {
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    ViewCatalog viewCatalog = Mockito.mock(ViewCatalog.class);
    Mockito.when(viewCatalog.dropView(Mockito.any()))
        .thenThrow(new UnsupportedOperationException("Catalog does not support view operations"));
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), catalogHandle(tableCatalog, viewCatalog));

    // A catalog that does not support views can report it with the request to drop the view
    // itself: the Gravitino client turns the server's rejection of a catalog without view
    // operations into an UnsupportedOperationException. The report is not a failure of the drop.
    ObjectPath tablePath = new ObjectPath("db", "tbl");
    Assertions.assertThrows(
        TableNotExistException.class, () -> catalog.dropTable(tablePath, false));
    Assertions.assertDoesNotThrow(() -> catalog.dropTable(tablePath, true));

    Mockito.verify(tableCatalog, Mockito.times(2)).dropTable(NameIdentifier.of("db", "tbl"));
    Mockito.verify(viewCatalog, Mockito.times(2)).dropView(NameIdentifier.of("db", "tbl"));
    Assertions.assertTrue(catalog.invalidatedTables.isEmpty());
  }

  @Test
  public void testGetGravitinoViewChangesSetAndRemoveProperty() {
    List<TableChange> tableChanges =
        ImmutableList.of(TableChange.set("k1", "v1"), TableChange.reset("k2"));

    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();

    BaseCatalog catalog = new TestableBaseCatalog(null, null);
    ViewChange[] changes =
        catalog.toReplaceViewChange(
            tableChanges, resolveView(schema, "SELECT 1", "comment"), Dialects.FLINK);

    Assertions.assertEquals(2, changes.length);
    Assertions.assertInstanceOf(ViewChange.SetProperty.class, changes[0]);
    Assertions.assertEquals("k1", ((ViewChange.SetProperty) changes[0]).getProperty());
    Assertions.assertEquals("v1", ((ViewChange.SetProperty) changes[0]).getValue());

    Assertions.assertInstanceOf(ViewChange.RemoveProperty.class, changes[1]);
    Assertions.assertEquals("k2", ((ViewChange.RemoveProperty) changes[1]).getProperty());
  }

  @Test
  public void testGetGravitinoViewChangesBodyReplaceOnStructuralChange() {
    List<TableChange> tableChanges =
        ImmutableList.of(
            TableChange.add(Column.physical("id", DataTypes.INT())), TableChange.set("k1", "v1"));

    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();

    BaseCatalog catalog = new TestableBaseCatalog(null, null);
    ViewChange[] changes =
        catalog.toReplaceViewChange(
            tableChanges, resolveView(schema, "SELECT id FROM t", "new comment"), Dialects.FLINK);

    // Should have exactly one SetProperty and one ReplaceView (order may vary)
    Assertions.assertEquals(2, changes.length);
    ViewChange.SetProperty setProp =
        (ViewChange.SetProperty)
            Arrays.stream(changes)
                .filter(c -> c instanceof ViewChange.SetProperty)
                .findFirst()
                .orElseThrow(() -> new AssertionError("expected SetProperty"));
    Assertions.assertEquals("k1", setProp.getProperty());
    Assertions.assertEquals("v1", setProp.getValue());

    ViewChange.ReplaceView replaceView =
        (ViewChange.ReplaceView)
            Arrays.stream(changes)
                .filter(c -> c instanceof ViewChange.ReplaceView)
                .findFirst()
                .orElseThrow(() -> new AssertionError("expected ReplaceView"));
    Assertions.assertEquals("new comment", replaceView.getComment());
    Assertions.assertEquals(1, replaceView.getRepresentations().length);
    Assertions.assertInstanceOf(SQLRepresentation.class, replaceView.getRepresentations()[0]);
    SQLRepresentation sqlRep = (SQLRepresentation) replaceView.getRepresentations()[0];
    Assertions.assertEquals(Dialects.FLINK, sqlRep.dialect());
    Assertions.assertEquals("SELECT id FROM t", sqlRep.sql());
  }

  @Test
  public void testGetGravitinoViewChangesFullReplace() {
    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
    CatalogView existing =
        CatalogView.of(schema, "old comment", "SELECT 1", "SELECT 1", Collections.emptyMap());

    BaseCatalog catalog = new TestableBaseCatalog(null, null);
    ViewChange[] changes =
        catalog.toReplaceViewChange(
            existing, resolveView(schema, "SELECT 2", "new comment"), Dialects.FLINK);

    Assertions.assertEquals(1, changes.length);
    Assertions.assertInstanceOf(ViewChange.ReplaceView.class, changes[0]);
    ViewChange.ReplaceView replaceView = (ViewChange.ReplaceView) changes[0];
    Assertions.assertEquals("new comment", replaceView.getComment());
    Representation[] reps = replaceView.getRepresentations();
    Assertions.assertEquals(1, reps.length);
    SQLRepresentation sqlRep = (SQLRepresentation) reps[0];
    Assertions.assertEquals("SELECT 2", sqlRep.sql());
    Assertions.assertEquals(Dialects.FLINK, sqlRep.dialect());
  }

  /**
   * Helper to build a minimal {@link org.apache.flink.table.catalog.ResolvedCatalogView} for
   * testing view-change conversion.
   */
  private static ResolvedCatalogView resolveView(Schema schema, String query, String comment) {
    CatalogView catalogView = CatalogView.of(schema, comment, query, query, Collections.emptyMap());
    ResolvedSchema resolvedSchema =
        ResolvedSchema.of(
            schema.getColumns().stream()
                .map(
                    c -> {
                      if (c instanceof Schema.UnresolvedPhysicalColumn) {
                        Schema.UnresolvedPhysicalColumn pc = (Schema.UnresolvedPhysicalColumn) c;
                        return Column.physical(pc.getName(), DataTypes.INT());
                      }
                      return Column.physical(c.getName(), DataTypes.INT());
                    })
                .collect(Collectors.toList()));
    return new ResolvedCatalogView(catalogView, resolvedSchema);
  }

  @Test
  public void testBaseCatalogViewDialectFallbackOrderIsFLINKThenHIVE() {
    BaseCatalog catalog = new TestableBaseCatalog(null, null);
    List<String> order = catalog.viewDialectFallbackOrder();
    Assertions.assertEquals(2, order.size());
    Assertions.assertEquals(Dialects.FLINK, order.get(0));
    Assertions.assertEquals(Dialects.HIVE, order.get(1));
  }

  @Test
  public void testBaseCatalogBuildViewRepresentationsProducesSingleFlinkEntry() {
    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
    ResolvedCatalogView view = resolveView(schema, "SELECT id FROM t", "comment");
    BaseCatalog catalog = new TestableBaseCatalog(null, null);
    Representation[] reps = catalog.buildViewRepresentations(view);
    Assertions.assertEquals(1, reps.length);
    Assertions.assertInstanceOf(SQLRepresentation.class, reps[0]);
    SQLRepresentation sqlRep = (SQLRepresentation) reps[0];
    Assertions.assertEquals(Dialects.FLINK, sqlRep.dialect());
    Assertions.assertEquals("SELECT id FROM t", sqlRep.sql());
  }

  @Test
  public void testPaimonLikeViewDialectFallbackOrderIsFLINKThenHIVEThenQUERY() {
    BaseCatalog catalog = new PaimonLikeBaseCatalog();
    List<String> order = catalog.viewDialectFallbackOrder();
    Assertions.assertEquals(3, order.size());
    Assertions.assertEquals(Dialects.FLINK, order.get(0));
    Assertions.assertEquals(Dialects.HIVE, order.get(1));
    Assertions.assertEquals(PaimonConstants.VIEW_QUERY_DIALECT, order.get(2));
  }

  @Test
  public void testPaimonLikeBuildViewRepresentationsProducesBothFlinkAndQueryDialects() {
    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
    ResolvedCatalogView view = resolveView(schema, "SELECT id FROM t", "comment");
    BaseCatalog catalog = new PaimonLikeBaseCatalog();
    Representation[] reps = catalog.buildViewRepresentations(view);
    Assertions.assertEquals(2, reps.length);
    SQLRepresentation first = (SQLRepresentation) reps[0];
    Assertions.assertEquals(Dialects.FLINK, first.dialect());
    Assertions.assertEquals("SELECT id FROM t", first.sql());
    SQLRepresentation second = (SQLRepresentation) reps[1];
    Assertions.assertEquals(PaimonConstants.VIEW_QUERY_DIALECT, second.dialect());
    Assertions.assertEquals("SELECT id FROM t", second.sql());
  }

  /**
   * Returns a mock {@link Catalog} whose {@code asViewCatalog()} throws
   * UnsupportedOperationException.
   */
  private static Catalog mockUnsupportedViewCatalog() {
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    Mockito.when(gravitinoCatalog.asViewCatalog())
        .thenThrow(new UnsupportedOperationException("views not supported"));
    return gravitinoCatalog;
  }

  /** Simulates a Paimon-like catalog that overrides dialect hooks. */
  private class PaimonLikeBaseCatalog extends BaseCatalog {

    PaimonLikeBaseCatalog() {
      super(
          "paimon-test",
          Collections.emptyMap(),
          "default",
          Mockito.mock(SchemaAndTablePropertiesConverter.class),
          Mockito.mock(PartitionConverter.class));
    }

    @Override
    protected CatalogCompat catalogCompat() {
      return TestBaseCatalog.this.catalogCompat();
    }

    @Override
    protected AbstractCatalog realCatalog() {
      return null;
    }

    @Override
    protected Catalog catalog() {
      return null;
    }

    @Override
    protected List<String> viewDialectFallbackOrder() {
      return Arrays.asList(Dialects.FLINK, Dialects.HIVE, PaimonConstants.VIEW_QUERY_DIALECT);
    }

    @Override
    protected Representation[] buildViewRepresentations(ResolvedCatalogView view) {
      String sql = view.getExpandedQuery();
      return new Representation[] {
        buildSqlRepresentation(Dialects.FLINK, sql)[0],
        buildSqlRepresentation(PaimonConstants.VIEW_QUERY_DIALECT, sql)[0]
      };
    }
  }

  @Test
  public void testAlterTableWithEmptyTableChangesSkipsAlterCall() throws Exception {
    // Flink may invoke alterTable with an empty change list (a no-op alter). The connector must
    // not forward an empty update list to Gravitino, which would fail server-side with
    // "updates must not be empty".
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);

    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
    CatalogBaseTable table =
        catalogCompat()
            .createCatalogTable(
                schema, "comment", ImmutableList.of(), ImmutableMap.of("key", "value"));

    TestableBaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog, table);

    catalog.alterTable(new ObjectPath("db", "tbl"), table, Collections.emptyList(), false);

    Mockito.verify(tableCatalog, Mockito.never()).alterTable(Mockito.any(), Mockito.any());
  }

  @Test
  public void testAlterTableWithCommentOnlyAndUnchangedCommentSkipsAlterCall() throws Exception {
    // The two-argument alterTable diffs only the comment. When the comment is unchanged no
    // TableChange is produced, so the connector must skip the alter call instead of forwarding an
    // empty update list.
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);

    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
    CatalogBaseTable table =
        catalogCompat()
            .createCatalogTable(
                schema, "comment", ImmutableList.of(), ImmutableMap.of("key", "value"));

    TestableBaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), gravitinoCatalog, table);

    catalog.alterTable(new ObjectPath("db", "tbl"), table, false);

    Mockito.verify(tableCatalog, Mockito.never()).alterTable(Mockito.any(), Mockito.any());
  }

  @Test
  public void testAlterTableWithCommentChangeForwardsAlterCall() throws Exception {
    // A comment change produces a TableChange, so the alter must be forwarded to Gravitino.
    Catalog gravitinoCatalog = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(gravitinoCatalog.asTableCatalog()).thenReturn(tableCatalog);

    Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
    CatalogBaseTable existingTable =
        catalogCompat()
            .createCatalogTable(
                schema, "old comment", ImmutableList.of(), ImmutableMap.of("key", "value"));
    CatalogBaseTable newTable =
        catalogCompat()
            .createCatalogTable(
                schema, "new comment", ImmutableList.of(), ImmutableMap.of("key", "value"));

    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), gravitinoCatalog, existingTable);

    catalog.alterTable(new ObjectPath("db", "tbl"), newTable, false);

    Mockito.verify(tableCatalog, Mockito.times(1)).alterTable(Mockito.any(), Mockito.any());
  }

  /**
   * Computed columns, metadata columns and watermarks cannot be represented by Gravitino columns.
   * createTable must reject them instead of storing plain physical columns without the watermark.
   */
  @Test
  void testCreateTableRejectsComputedAndMetadataColumnsAndWatermarks() {
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), mockedCatalogHandle());

    // computed column: b AS a + 1
    List<Column> computed =
        Arrays.asList(
            Column.physical("a", DataTypes.INT()),
            Column.computed("b", resolvedExpression("a", DataTypes.INT())));
    ResolvedCatalogTable computedTable =
        resolvedCatalogTable(resolvedSchema(computed, Collections.emptyList()));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> catalog.createTable(new ObjectPath("db", "t1"), computedTable, false));
    // Flink calls createTable for CREATE TABLE IF NOT EXISTS even when the table exists, and the
    // check runs before the Gravitino call, so IF NOT EXISTS is rejected too.
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> catalog.createTable(new ObjectPath("db", "t1"), computedTable, true));

    // metadata column: m INT METADATA
    List<Column> metadata =
        Arrays.asList(
            Column.physical("a", DataTypes.INT()),
            Column.metadata("m", DataTypes.INT(), null, false));
    ResolvedCatalogTable metadataTable =
        resolvedCatalogTable(resolvedSchema(metadata, Collections.emptyList()));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> catalog.createTable(new ObjectPath("db", "t4"), metadataTable, false));

    // watermark spec on a timestamp column
    List<WatermarkSpec> watermarkSpecs =
        Collections.singletonList(
            WatermarkSpec.of("a", resolvedExpression("a", DataTypes.TIMESTAMP_LTZ(3))));
    ResolvedCatalogTable watermarkedTable =
        resolvedCatalogTable(
            resolvedSchema(
                Collections.singletonList(Column.physical("a", DataTypes.TIMESTAMP_LTZ(3))),
                watermarkSpecs));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> catalog.createTable(new ObjectPath("db", "t2"), watermarkedTable, false));

    // plain physical column still creates
    ResolvedCatalogTable plainTable =
        resolvedCatalogTable(
            resolvedSchema(
                Collections.singletonList(Column.physical("a", DataTypes.INT())),
                Collections.emptyList()));
    Assertions.assertDoesNotThrow(
        () -> catalog.createTable(new ObjectPath("db", "t3"), plainTable, false));
  }

  /**
   * ALTER TABLE ... ADD of a computed or metadata column must be rejected like createTable does,
   * while adding a physical column still goes through.
   */
  @Test
  void testAlterTableRejectsComputedAndMetadataColumns() throws Exception {
    Catalog gravitinoCatalogHandle = Mockito.mock(Catalog.class);
    TableCatalog tableCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(gravitinoCatalogHandle.asTableCatalog()).thenReturn(tableCatalog);

    Schema schema = Schema.newBuilder().column("a", DataTypes.INT()).build();
    CatalogTable existing =
        catalogCompat().createCatalogTable(schema, null, ImmutableList.of(), ImmutableMap.of());
    TestableBaseCatalog catalog =
        new TestableBaseCatalog(
            Mockito.mock(AbstractCatalog.class), gravitinoCatalogHandle, existing);

    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            catalog.alterTable(
                new ObjectPath("db", "t"),
                existing,
                Collections.singletonList(
                    TableChange.add(
                        Column.computed("b", resolvedExpression("a", DataTypes.INT())))),
                false));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            catalog.alterTable(
                new ObjectPath("db", "t"),
                existing,
                Collections.singletonList(
                    TableChange.add(Column.metadata("m", DataTypes.INT(), null, false))),
                false));

    Assertions.assertDoesNotThrow(
        () ->
            catalog.alterTable(
                new ObjectPath("db", "t"),
                existing,
                Collections.singletonList(TableChange.add(Column.physical("c", DataTypes.INT()))),
                false));
  }

  /**
   * The generic table advice is only given by catalogs that support generic tables, which is only
   * the Hive catalog.
   */
  @Test
  void testUnsupportedSchemaAdviceMentionsGenericTablesOnlyWhenSupported() {
    TestableBaseCatalog plain =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), mockedCatalogHandle());
    TestableBaseCatalog genericLike =
        new TestableBaseCatalog(Mockito.mock(AbstractCatalog.class), mockedCatalogHandle()) {
          @Override
          protected boolean supportsGenericTables() {
            return true;
          }
        };

    UnsupportedOperationException plainError =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                plain.createTable(
                    new ObjectPath("db", "t"),
                    resolvedCatalogTable(
                        resolvedSchema(
                            Collections.singletonList(
                                Column.computed("b", resolvedExpression("a", DataTypes.INT()))),
                            Collections.emptyList())),
                    false));
    Assertions.assertFalse(
        plainError.getMessage().contains("generic table"), plainError.getMessage());

    UnsupportedOperationException genericLikeError =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                genericLike.createTable(
                    new ObjectPath("db", "t"),
                    resolvedCatalogTable(
                        resolvedSchema(
                            Collections.singletonList(
                                Column.computed("b", resolvedExpression("a", DataTypes.INT()))),
                            Collections.emptyList())),
                    false));
    Assertions.assertTrue(
        genericLikeError.getMessage().contains("generic table"), genericLikeError.getMessage());

    // the watermark message follows the same conditional advice
    ResolvedCatalogTable watermarked =
        resolvedCatalogTable(
            resolvedSchema(
                Collections.singletonList(Column.physical("ts", DataTypes.TIMESTAMP_LTZ(3))),
                Collections.singletonList(
                    WatermarkSpec.of("ts", resolvedExpression("ts", DataTypes.TIMESTAMP_LTZ(3))))));
    UnsupportedOperationException plainWatermarkError =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> plain.createTable(new ObjectPath("db", "t"), watermarked, false));
    Assertions.assertFalse(
        plainWatermarkError.getMessage().contains("generic table"),
        plainWatermarkError.getMessage());
    Assertions.assertTrue(
        plainWatermarkError.getMessage().contains("column 'ts'"), plainWatermarkError.getMessage());
    UnsupportedOperationException genericLikeWatermarkError =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> genericLike.createTable(new ObjectPath("db", "t"), watermarked, false));
    Assertions.assertTrue(
        genericLikeWatermarkError.getMessage().contains("generic table"),
        genericLikeWatermarkError.getMessage());
  }

  private static Catalog mockedCatalogHandle() {
    Catalog handle = Mockito.mock(Catalog.class);
    Mockito.doReturn(Mockito.mock(TableCatalog.class)).when(handle).asTableCatalog();
    return handle;
  }

  /** A Gravitino catalog handle whose table and view catalogs are the given mocks. */
  private static Catalog catalogHandle(TableCatalog tableCatalog, ViewCatalog viewCatalog) {
    Catalog handle = Mockito.mock(Catalog.class);
    Mockito.when(handle.asTableCatalog()).thenReturn(tableCatalog);
    Mockito.when(handle.asViewCatalog()).thenReturn(viewCatalog);
    return handle;
  }

  private static ResolvedExpression resolvedExpression(String column, DataType dataType) {
    ResolvedExpression expression = Mockito.mock(ResolvedExpression.class);
    Mockito.when(expression.getOutputDataType()).thenReturn(dataType);
    Mockito.when(expression.asSerializableString()).thenReturn("`" + column + "`");
    return expression;
  }

  /**
   * Builds a resolved schema. The 3-argument constructor is deprecated from Flink 2.1 in favor of
   * the 4-argument one taking indexes, but it is the only signature shared by every supported Flink
   * version, so the deprecation is suppressed rather than routed through {@link CatalogCompat}.
   *
   * @param columns the schema columns
   * @param watermarkSpecs the watermark specs
   * @return a resolved schema
   */
  @SuppressWarnings("deprecation")
  private static ResolvedSchema resolvedSchema(
      List<Column> columns, List<WatermarkSpec> watermarkSpecs) {
    return new ResolvedSchema(columns, watermarkSpecs, null);
  }

  /**
   * Builds a resolved table from the given schema. The unresolved {@link CatalogTable} is created
   * through {@link #catalogCompat()}, because {@code CatalogTable.of(...)} was removed in Flink 2.x
   * while {@code CatalogTable.newBuilder()} only exists from Flink 1.20.
   *
   * @param schema the resolved schema to wrap
   * @return a resolved catalog table carrying the schema
   */
  private ResolvedCatalogTable resolvedCatalogTable(ResolvedSchema schema) {
    Schema.Builder builder = Schema.newBuilder();
    schema.getColumns().forEach(c -> builder.column(c.getName(), c.getDataType()));
    schema
        .getWatermarkSpecs()
        .forEach(
            w ->
                builder.watermark(
                    w.getRowtimeAttribute(), w.getWatermarkExpression().asSerializableString()));
    CatalogTable unresolved =
        catalogCompat()
            .createCatalogTable(
                builder.build(), null, Collections.emptyList(), Collections.emptyMap());
    return new ResolvedCatalogTable(unresolved, schema);
  }

  /**
   * The Gravitino catalog handle must be fetched once per catalog instance: the client has no
   * catalog cache and Flink consults catalog() on every table resolution, so a per-call fetch
   * doubled the REST traffic of each query.
   */
  @Test
  void testCatalogHandleFetchedOncePerInstance() {
    AtomicInteger loadCalls = new AtomicInteger();
    Catalog info = Mockito.mock(Catalog.class);
    GravitinoCatalogManager manager = Mockito.mock(GravitinoCatalogManager.class);
    Mockito.doAnswer(
            inv -> {
              loadCalls.incrementAndGet();
              return info;
            })
        .when(manager)
        .getGravitinoCatalogInfo(Mockito.anyString());

    try (MockedStatic<GravitinoCatalogManager> mocked =
        Mockito.mockStatic(GravitinoCatalogManager.class)) {
      mocked.when(GravitinoCatalogManager::get).thenReturn(manager);
      BaseCatalog catalog = catalogWithoutCatalogOverride();

      Assertions.assertSame(info, catalog.catalog());
      Assertions.assertSame(info, catalog.catalog());
      Assertions.assertSame(info, catalog.catalog());

      Assertions.assertEquals(1, loadCalls.get(), "catalog handle must be fetched exactly once");
    }
  }

  /**
   * A failed load must not be cached. On Flink 2.x, CREATE CATALOG opens the catalog before the
   * catalog store creates it in Gravitino, so the first catalog() call in open() fails with
   * NoSuchCatalogException and later calls must load the catalog again.
   */
  @Test
  void testCatalogHandleLoadFailureIsNotCached() {
    Catalog info = Mockito.mock(Catalog.class);
    GravitinoCatalogManager manager = Mockito.mock(GravitinoCatalogManager.class);
    Mockito.when(manager.getGravitinoCatalogInfo(Mockito.anyString()))
        .thenThrow(new NoSuchCatalogException("catalog test does not exist"))
        .thenReturn(info);

    try (MockedStatic<GravitinoCatalogManager> mocked =
        Mockito.mockStatic(GravitinoCatalogManager.class)) {
      mocked.when(GravitinoCatalogManager::get).thenReturn(manager);
      BaseCatalog catalog = catalogWithoutCatalogOverride();

      Assertions.assertThrows(NoSuchCatalogException.class, catalog::catalog);
      Assertions.assertSame(info, catalog.catalog());
      Assertions.assertSame(info, catalog.catalog());

      Mockito.verify(manager, Mockito.times(2)).getGravitinoCatalogInfo("test");
    }
  }

  /**
   * The handle keeps using the REST client of the manager that loaded it, so the catalog must be
   * loaded again after the shared manager is closed and created again.
   */
  @Test
  void testCatalogHandleReloadedWhenManagerIsReplaced() {
    Catalog first = Mockito.mock(Catalog.class);
    Catalog second = Mockito.mock(Catalog.class);
    GravitinoCatalogManager firstManager = Mockito.mock(GravitinoCatalogManager.class);
    GravitinoCatalogManager secondManager = Mockito.mock(GravitinoCatalogManager.class);
    Mockito.when(firstManager.getGravitinoCatalogInfo("test")).thenReturn(first);
    Mockito.when(secondManager.getGravitinoCatalogInfo("test")).thenReturn(second);

    try (MockedStatic<GravitinoCatalogManager> mocked =
        Mockito.mockStatic(GravitinoCatalogManager.class)) {
      mocked.when(GravitinoCatalogManager::get).thenReturn(firstManager);
      BaseCatalog catalog = catalogWithoutCatalogOverride();
      Assertions.assertSame(first, catalog.catalog());
      Assertions.assertSame(first, catalog.catalog());

      mocked.when(GravitinoCatalogManager::get).thenReturn(secondManager);
      Assertions.assertSame(second, catalog.catalog());
      Assertions.assertSame(second, catalog.catalog());

      Mockito.verify(firstManager, Mockito.times(1)).getGravitinoCatalogInfo("test");
      Mockito.verify(secondManager, Mockito.times(1)).getGravitinoCatalogInfo("test");
    }
  }

  /**
   * Builds a catalog that does not override catalog(), so tests exercise the memoization in
   * BaseCatalog.catalog() itself.
   */
  private BaseCatalog catalogWithoutCatalogOverride() {
    return new BaseCatalog(
        "test",
        Collections.emptyMap(),
        "default",
        Mockito.mock(SchemaAndTablePropertiesConverter.class),
        Mockito.mock(PartitionConverter.class)) {
      @Override
      protected AbstractCatalog realCatalog() {
        return null;
      }

      @Override
      protected CatalogCompat catalogCompat() {
        return TestBaseCatalog.this.catalogCompat();
      }
    };
  }

  private class TestableBaseCatalog extends BaseCatalog {

    private final AbstractCatalog delegate;
    private final Catalog gravitinoCatalog;
    private final CatalogBaseTable existingTable;
    private final List<ObjectPath> invalidatedTables = new ArrayList<>();

    TestableBaseCatalog(AbstractCatalog delegate, Catalog gravitinoCatalog) {
      this(delegate, gravitinoCatalog, null);
    }

    TestableBaseCatalog(
        AbstractCatalog delegate, Catalog gravitinoCatalog, CatalogBaseTable existingTable) {
      super(
          "test",
          Collections.emptyMap(),
          "default",
          Mockito.mock(SchemaAndTablePropertiesConverter.class),
          Mockito.mock(PartitionConverter.class));
      this.delegate = delegate;
      this.gravitinoCatalog = gravitinoCatalog;
      this.existingTable = existingTable;
    }

    @Override
    protected CatalogCompat catalogCompat() {
      return TestBaseCatalog.this.catalogCompat();
    }

    @Override
    protected AbstractCatalog realCatalog() {
      return delegate;
    }

    @Override
    protected Catalog catalog() {
      return gravitinoCatalog;
    }

    @Override
    public CatalogBaseTable getTable(ObjectPath tablePath) throws TableNotExistException {
      if (existingTable != null) {
        return existingTable;
      }
      return super.getTable(tablePath);
    }

    @Override
    protected void invalidateTable(ObjectPath tablePath) {
      // The native cache is not exercised in these unit tests; only the call is recorded.
      invalidatedTables.add(tablePath);
    }
  }
}
