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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.S3SecretKeyCredential;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.paimon.spark.SparkCatalog;
import org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions;
import org.apache.paimon.spark.procedure.Procedure;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;

/** Exercises the Spark 4 catalog against a real local Paimon warehouse. */
public class TestGravitinoPaimonCatalogSpark40 {

  @TempDir Path temporaryDirectory;
  private final Catalog catalog = mock(Catalog.class, RETURNS_DEEP_STUBS);

  @BeforeEach
  void setUp() {
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.provider()).thenReturn("lakehouse-paimon");
    GravitinoClient client = mock(GravitinoClient.class);
    when(client.loadCatalog("gp")).thenReturn(catalog);
    GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> client);
  }

  @AfterEach
  void tearDown() {
    GravitinoCatalogManager.get().close();
  }

  @Test
  void testHiveMetastoreConfigurationAndCredentials() {
    when(catalog.properties())
        .thenReturn(
            Map.of(
                "catalog-backend",
                "hive",
                "uri",
                "thrift://metastore:9083",
                "warehouse",
                "s3://bucket/warehouse"));
    when(catalog.supportsSecrets().getSecrets()).thenReturn(Map.of());
    when(catalog.supportsCredentials().getCredentials())
        .thenReturn(new Credential[] {new S3SecretKeyCredential("access", "secret")});
    try (MockedConstruction<SparkCatalog> backends = mockConstruction(SparkCatalog.class)) {
      new GravitinoPaimonCatalogSpark40().initialize("gp", new CaseInsensitiveStringMap(Map.of()));
      ArgumentCaptor<CaseInsensitiveStringMap> options =
          ArgumentCaptor.forClass(CaseInsensitiveStringMap.class);
      verify(backends.constructed().get(0)).initialize(eq("hive"), options.capture());
      assertEquals("hive", options.getValue().get("metastore"));
      assertEquals("thrift://metastore:9083", options.getValue().get("uri"));
      assertEquals("s3://bucket/warehouse", options.getValue().get("warehouse"));
      assertEquals("access", options.getValue().get("s3.access-key"));
      assertEquals("secret", options.getValue().get("s3.secret-key"));
    }
  }

  @Test
  void testReadWriteAndProceduresAgainstPaimonWarehouse() throws Exception {
    String warehouse = temporaryDirectory.resolve("warehouse").toUri().toString();

    when(catalog.properties())
        .thenReturn(Map.of("catalog-backend", "filesystem", "warehouse", warehouse));
    when(catalog.supportsSecrets().getSecrets()).thenReturn(Map.of());
    when(catalog.supportsCredentials().getCredentials()).thenReturn(new Credential[0]);
    Table table = mock(Table.class);
    when(table.name()).thenReturn("records");
    when(table.columns())
        .thenReturn(
            new Column[] {
              Column.of("id", Types.IntegerType.get()), Column.of("value", Types.StringType.get())
            });
    when(table.properties()).thenReturn(Map.of("bucket", "-1"));
    when(table.partitioning()).thenReturn(new Transform[0]);
    when(table.distribution()).thenReturn(Distributions.NONE);
    when(table.sortOrder()).thenReturn(new SortOrder[0]);
    when(catalog.asTableCatalog().loadTable(any(NameIdentifier.class), anySet())).thenReturn(table);
    when(catalog.asTableCatalog().listTables(Namespace.of("db")))
        .thenReturn(new NameIdentifier[] {NameIdentifier.of("db", "records")});
    SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("test-paimon-spark40")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.extensions", PaimonSparkSessionExtensions.class.getName())
            .config("spark.sql.catalog.backend", "org.apache.paimon.spark.SparkCatalog")
            .config("spark.sql.catalog.backend.warehouse", warehouse)
            .config("spark.sql.catalog.gp", GravitinoPaimonCatalogSpark40.class.getName())
            .getOrCreate();
    try {
      spark.sql("CREATE NAMESPACE backend.db");
      spark.sql(
          "CREATE TABLE backend.db.records (id INT, value STRING) TBLPROPERTIES ('bucket'='-1')");
      assertEquals(
          "records", spark.sql("SHOW TABLES IN gp.db").head().getAs("tableName").toString());
      spark.sql("INSERT INTO gp.db.records VALUES (1, 'first'), (2, 'second')");
      List<Row> expected = List.of(RowFactory.create(1, "first"), RowFactory.create(2, "second"));
      String query = "SELECT id, value FROM gp.db.records ORDER BY id";
      assertEquals(expected, spark.sql(query).collectAsList());
      GravitinoPaimonCatalogSpark40 wrapper =
          assertInstanceOf(
              GravitinoPaimonCatalogSpark40.class,
              spark.sessionState().catalogManager().catalog("gp"));
      assertInstanceOf(
          SparkPaimonTable.class, wrapper.loadTable(Identifier.of(new String[] {"db"}, "records")));
      assertThrows(
          UnsupportedOperationException.class,
          () -> wrapper.loadProcedure(Identifier.of(new String[] {"sys"}, "compact_database")));
      Procedure compact = wrapper.loadProcedure(Identifier.of(new String[] {"sys"}, "compact"));
      NameIdentifier target = NameIdentifier.of("db", "records");
      Set<Privilege.Name> writePrivilege = Set.of(Privilege.Name.MODIFY_TABLE);
      TableCatalog tableCatalog = catalog.asTableCatalog();
      clearInvocations(tableCatalog);
      when(tableCatalog.loadTable(target, writePrivilege))
          .thenThrow(new ForbiddenException("write permission required"))
          .thenReturn(table);

      assertThrows(
          ForbiddenException.class,
          () ->
              compact.call(
                  new GenericInternalRow(new Object[] {UTF8String.fromString("db.records")})));
      verify(tableCatalog).loadTable(target, writePrivilege);
      clearInvocations(tableCatalog);

      Procedure cleanup =
          wrapper.loadProcedure(Identifier.of(new String[] {"sys"}, "remove_orphan_files"));
      when(tableCatalog.loadTable(target, writePrivilege))
          .thenThrow(new ForbiddenException("write permission required"))
          .thenReturn(table);
      assertThrows(
          ForbiddenException.class,
          () ->
              cleanup.call(
                  new GenericInternalRow(new Object[] {UTF8String.fromString("db.records")})));
      verify(tableCatalog).loadTable(target, writePrivilege);
      clearInvocations(tableCatalog);

      spark.sql("CALL gp.sys.compact(table => 'db.records')").collectAsList();
      verify(tableCatalog).loadTable(target, writePrivilege);
      assertEquals(expected, spark.sql(query).collectAsList());
      assertEquals(
          expected,
          spark.sql("SELECT id, value FROM backend.db.records ORDER BY id").collectAsList());
      verify(catalog.asTableCatalog(), atLeastOnce())
          .loadTable(NameIdentifier.of("db", "records"), Set.of(Privilege.Name.SELECT_TABLE));
    } finally {
      spark.stop();
      SparkSession.clearActiveSession();
      SparkSession.clearDefaultSession();
    }
  }
}
