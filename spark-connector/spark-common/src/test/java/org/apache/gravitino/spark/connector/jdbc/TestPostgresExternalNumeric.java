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

package org.apache.gravitino.spark.connector.jdbc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTable;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestPostgresExternalNumeric {
  private static final String URL = "jdbc:h2:mem:pg_numeric";

  @Test
  void testExternalNumericReaderSchema() throws Exception {
    try (SparkSession spark = session();
        Connection connection = DriverManager.getConnection(URL)) {
      checkReaderSchema(connection);
    }
  }

  @Test
  void testCatalogReadsIdAndExternalNumeric() throws Exception {
    Table metadata = mock(Table.class);
    when(metadata.name()).thenReturn("AMOUNTS");
    when(metadata.columns())
        .thenReturn(
            new Column[] {
              Column.of("ID", Types.IntegerType.get()),
              Column.of("N", Types.ExternalType.of("numeric(3,5)"))
            });
    TableCatalog tables = mock(TableCatalog.class);
    when(tables.loadTable(any(NameIdentifier.class), anySet())).thenReturn(metadata);
    Catalog source = mock(Catalog.class);
    when(source.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(source.provider()).thenReturn("jdbc-postgresql");
    when(source.properties())
        .thenReturn(
            Map.of(
                "jdbc-url",
                URL,
                "jdbc-driver",
                "org.h2.Driver",
                "jdbc-user",
                "SA",
                "jdbc-password",
                ""));
    when(source.supportsSecrets()).thenThrow(new UnsupportedOperationException());
    when(source.supportsCredentials()).thenThrow(new UnsupportedOperationException());
    when(source.asTableCatalog()).thenReturn(tables);
    GravitinoClient client = mock(GravitinoClient.class);
    when(client.loadCatalog("pg_numeric")).thenReturn(source);
    GravitinoCatalogManager manager =
        GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> client);
    try (SparkSession spark = session();
        Connection connection = DriverManager.getConnection(URL, "SA", "");
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE TABLE AMOUNTS (ID INT, N NUMERIC(3,5))");
      statement.execute("INSERT INTO AMOUNTS VALUES (1, 0.00123), (2, NULL)");
      // Spark must discover the whole schema even when the projection omits the NUMERIC.
      Assertions.assertEquals(
          List.of(RowFactory.create(1), RowFactory.create(2)),
          spark.sql("SELECT ID FROM pg_numeric.PUBLIC.AMOUNTS ORDER BY ID").collectAsList());
      Assertions.assertEquals(
          List.of(RowFactory.create(1, "0.00123"), RowFactory.create(2, null)),
          spark.sql("SELECT ID, N FROM pg_numeric.PUBLIC.AMOUNTS ORDER BY ID").collectAsList());
    } finally {
      manager.close();
    }
  }

  private static SparkSession session() {
    return SparkSession.builder()
        .master("local[1]")
        .appName("pg-numeric")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalog.pg_numeric", GravitinoJdbcCatalog.class.getName())
        .getOrCreate();
  }

  private static void checkReaderSchema(Connection keepAlive) throws SQLException {
    try (Statement statement = keepAlive.createStatement()) {
      statement.execute(
          "CREATE TABLE PUBLIC.NUMS (ID INT, \"a\"\"b\" NUMERIC(42,10), AMT NUMERIC(38,18), N NUMERIC)");
    }
    Column[] columns = {
      Column.of("ID", Types.IntegerType.get()),
      Column.of("a\"b", Types.ExternalType.of("numeric(42,10)")),
      Column.of("AMT", Types.DecimalType.of(38, 18)),
      Column.of("N", Types.ExternalType.of("numeric"))
    };
    Map<String, String> options = new HashMap<>(Map.of("url", URL, "driver", "org.h2.Driver"));
    Identifier ident = Identifier.of(new String[] {"PUBLIC"}, "NUMS");
    JDBCTable table = GravitinoJdbcCatalog.loadPostgresNumericTable(options, ident, columns);
    Assertions.assertEquals(DataTypes.IntegerType, table.schema().apply("ID").dataType());
    Assertions.assertEquals(DataTypes.StringType, table.schema().apply("a\"b").dataType());
    Assertions.assertEquals(
        DataTypes.createDecimalType(38, 18), table.schema().apply("AMT").dataType());
    Assertions.assertEquals(DataTypes.StringType, table.schema().apply("N").dataType());
    Assertions.assertEquals("\"PUBLIC\".\"NUMS\"", table.jdbcOptions().tableOrQuery());
    Assertions.assertFalse(options.containsKey("dbtable"));
  }
}
