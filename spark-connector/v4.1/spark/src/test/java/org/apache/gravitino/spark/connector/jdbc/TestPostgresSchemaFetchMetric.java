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

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Types;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRelation;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTable;
import org.apache.spark.sql.execution.metric.SQLMetric;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestPostgresSchemaFetchMetric {
  @Test
  void testExternalNumericScanRetainsSchemaFetchTime() throws Exception {
    String url = "jdbc:h2:mem:pg_schema_metric";
    try (SparkSession spark =
            SparkSession.builder()
                .master("local[1]")
                .appName("pg-schema-metric")
                .config("spark.ui.enabled", "false")
                .getOrCreate();
        Connection connection = DriverManager.getConnection(url);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE TABLE NUMS (N NUMERIC(3,5))");
      JDBCTable table =
          GravitinoJdbcCatalog.loadPostgresNumericTable(
              Map.of("url", url, "driver", "org.h2.Driver"),
              Identifier.of(new String[] {"PUBLIC"}, "NUMS"),
              new Column[] {Column.of("N", Types.ExternalType.of("numeric(3,5)"))});
      String key = JDBCRelation.schemaFetchKey();
      SQLMetric metric = table.additionalMetrics().apply(key);
      Assertions.assertTrue(metric.value() > 0);
      Assertions.assertSame(
          metric,
          table
              .newScanBuilder(new CaseInsensitiveStringMap(Map.of()))
              .additionalMetrics()
              .apply(key));
    }
  }
}
