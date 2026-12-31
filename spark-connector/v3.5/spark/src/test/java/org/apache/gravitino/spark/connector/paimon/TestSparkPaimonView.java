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

package org.apache.gravitino.spark.connector.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Dialects;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.authorization.GravitinoAuthorizationSparkSessionExtensions;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.paimon.spark.SparkCatalog;
import org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestSparkPaimonView {

  @TempDir Path warehouse;

  private ViewCatalog views;
  private TableCatalog tables;
  private SparkSession spark;

  @BeforeEach
  void setUp() {
    GravitinoClient client = mock(GravitinoClient.class);
    Catalog catalog = mock(Catalog.class);
    views = mock(ViewCatalog.class);
    tables = mock(TableCatalog.class);
    when(client.loadCatalog("gp")).thenReturn(catalog);
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.provider()).thenReturn("lakehouse-paimon");
    String location = warehouse.toUri().toString();
    when(catalog.properties())
        .thenReturn(Map.of("warehouse", location, "catalog-backend", "filesystem"));
    when(catalog.supportsSecrets()).thenThrow(new UnsupportedOperationException());
    when(catalog.supportsCredentials()).thenThrow(new UnsupportedOperationException());
    when(catalog.asViewCatalog()).thenReturn(views);
    when(catalog.asTableCatalog()).thenReturn(tables);
    when(tables.loadTable(any(), any())).thenThrow(new NoSuchTableException("No such table"));
    when(views.loadView(any())).thenThrow(new NoSuchViewException("No such view"));
    GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> client);
    spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("paimon-view")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.view.maxNestedViewDepth", "5")
            .config("spark.sql.catalog.gp", GravitinoPaimonCatalogSpark35.class.getName())
            .config("spark.sql.catalog.backend", SparkCatalog.class.getName())
            .config("spark.sql.catalog.backend.warehouse", location)
            .config(
                "spark.sql.extensions",
                GravitinoAuthorizationSparkSessionExtensions.class.getName()
                    + ","
                    + PaimonSparkSessionExtensions.class.getName())
            .getOrCreate();
  }

  @AfterEach
  void tearDown() {
    spark.stop();
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
    GravitinoCatalogManager.get().close();
  }

  @Test
  void testReadThreePartViewWithProjectionAndFilter() {
    addView("source_view", sql("query", "SELECT id, 'source' AS query_label FROM range(3);"));
    addView(
        "report",
        sql(Dialects.SPARK, "SELECT id, label FROM source_view"),
        sql("query", "SELECT 999L, 'wrong dialect'"));

    assertEquals(
        List.of(RowFactory.create("source", 2L)),
        spark.sql("SELECT label, id FROM gp.reporting.report WHERE id = 2").collectAsList());
    verify(views, atLeastOnce()).loadView(NameIdentifier.of("reporting", "source_view"));
    assertEquals("default", spark.catalog().currentDatabase());
  }

  @Test
  void testReadViewWithoutDeclaredColumns() {
    addView("report", new Column[0], sql("query", "SELECT 1 AS id"));

    Dataset<Row> query = spark.sql("SELECT id FROM gp.reporting.report WHERE id = 1");
    assertEquals(List.of(RowFactory.create(1)), query.collectAsList());
    assertEquals(DataTypes.IntegerType, query.schema().apply(0).dataType());
  }

  @Test
  void testInferViewSchemaInItsOwnNamespace() {
    addView("source_view", sql("query", "SELECT id, 'source' AS label FROM range(2)"));
    addView("report", new Column[0], sql("query", "SELECT id, label FROM source_view"));

    assertEquals(
        List.of(RowFactory.create("source")),
        spark.sql("SELECT label FROM gp.reporting.report WHERE id = 1").collectAsList());
  }

  @ParameterizedTest
  @ValueSource(strings = {" -- report; trailing comment", " /* report; /* nested */ comment */"})
  void testReadViewWithCommentAfterStatementDelimiter(String comment) {
    addView("report", sql("query", "SELECT 1L AS id, '🙂; -- literal' AS label;" + comment));

    assertEquals(
        List.of(RowFactory.create(1L, "🙂; -- literal")),
        spark.sql("SELECT * FROM gp.reporting.report").collectAsList());
  }

  @Test
  void testReadExistingViewOverARealPaimonTable() {
    spark.sql("CREATE NAMESPACE backend.reporting");
    spark.sql("CREATE TABLE backend.reporting.records (id BIGINT, label STRING)");
    spark.sql("INSERT INTO backend.reporting.records VALUES (1L, 'first'), (2L, 'second')");

    Table table = mock(Table.class);
    when(table.name()).thenReturn("records");
    when(table.columns()).thenReturn(columns());
    when(table.properties()).thenReturn(Map.of());
    when(table.partitioning()).thenReturn(new Transform[0]);
    when(table.distribution()).thenReturn(Distributions.NONE);
    when(table.sortOrder()).thenReturn(new SortOrder[0]);
    doReturn(table).when(tables).loadTable(eq(NameIdentifier.of("reporting", "records")), any());
    addView("report", sql("query", "SELECT id, label FROM records"));

    Dataset<Row> query =
        spark.sql("SELECT report.label FROM gp.reporting.report WHERE report.id = 2");
    assertEquals(List.of(RowFactory.create("second")), query.collectAsList());
    String plan = query.queryExecution().executedPlan().toString();
    assertTrue(plan.contains("BatchScan"), plan);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRejectRecursiveView(boolean hasDeclaredColumns) {
    addView(
        "report",
        hasDeclaredColumns ? columns() : new Column[0],
        sql("query", "SELECT id, label FROM report"));

    Exception error =
        assertThrows(
            Exception.class, () -> spark.sql("SELECT * FROM gp.reporting.report").collectAsList());
    assertTrue(error.getMessage().contains("maximum view resolution depth"), error.getMessage());
  }

  @Test
  void testRejectUnsupportedDialect() {
    addView("report", sql(Dialects.FLINK, "SELECT 1L, 'flink'"));

    UnsupportedOperationException error =
        assertThrows(
            UnsupportedOperationException.class,
            () -> spark.sql("SELECT * FROM gp.reporting.report").collectAsList());
    assertTrue(error.getMessage().contains("requires Spark SQL or Paimon query SQL"));
  }

  @Test
  void testRejectNonQueryPaimonRepresentation() {
    addView("report", sql("query", "DROP TABLE gp.reporting.input"));

    UnsupportedOperationException error =
        assertThrows(
            UnsupportedOperationException.class,
            () -> spark.sql("SELECT * FROM gp.reporting.report").collectAsList());
    assertTrue(error.getMessage().contains("does not contain a Spark-compatible query"));
  }

  @Test
  void testDeniedView() {
    doThrow(new ForbiddenException("View access denied"))
        .when(views)
        .loadView(NameIdentifier.of("reporting", "report"));

    Exception error =
        assertThrows(
            Exception.class, () -> spark.sql("SELECT * FROM gp.reporting.report").collectAsList());
    assertTrue(error.getMessage().contains("SELECT_VIEW"), error.getMessage());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testDeniedSourceTableOfReadableView(boolean hasDeclaredColumns) {
    addView(
        "report",
        hasDeclaredColumns ? columns() : new Column[0],
        sql("query", "SELECT id, label FROM records"));
    doThrow(new ForbiddenException("Source table access denied"))
        .when(tables)
        .loadTable(eq(NameIdentifier.of("reporting", "records")), any());

    Exception error =
        assertThrows(
            Exception.class, () -> spark.sql("SELECT * FROM gp.reporting.report").collectAsList());
    assertTrue(error.getMessage().contains("SELECT_TABLE"), error.getMessage());
  }

  private void addView(String name, Representation... representations) {
    addView(name, columns(), representations);
  }

  private void addView(String name, Column[] columns, Representation... representations) {
    View view = mock(View.class);
    when(view.name()).thenReturn(name);
    when(view.columns()).thenReturn(columns);
    when(view.representations()).thenReturn(representations);
    when(view.sqlFor(any())).thenCallRealMethod();
    doReturn(view).when(views).loadView(NameIdentifier.of("reporting", name));
  }

  private static Column[] columns() {
    return new Column[] {
      Column.of("id", Types.LongType.get()), Column.of("label", Types.StringType.get())
    };
  }

  private static SQLRepresentation sql(String dialect, String text) {
    return SQLRepresentation.builder().withDialect(dialect).withSql(text).build();
  }
}
