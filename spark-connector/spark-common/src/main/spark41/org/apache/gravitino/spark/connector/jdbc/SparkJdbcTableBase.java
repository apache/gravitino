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

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRDD;
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRelation;
import org.apache.spark.sql.execution.datasources.jdbc.JdbcUtils;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTable;
import org.apache.spark.sql.execution.metric.SQLMetric;
import org.apache.spark.sql.execution.metric.SQLMetrics;
import org.apache.spark.sql.types.StructType;
import scala.collection.immutable.HashMap;

/**
 * Carries the {@code JDBCTable} constructor call for {@link SparkJdbcTable}. Spark 4.1 added a
 * fourth constructor parameter, so each Spark line has its own copy of this class while the table
 * itself stays shared.
 */
public abstract class SparkJdbcTableBase extends JDBCTable {

  /**
   * Creates the JDBC table this wrapper stands in for.
   *
   * @param identifier the table identifier
   * @param jdbcTable the JDBC table Spark loaded
   */
  protected SparkJdbcTableBase(Identifier identifier, JDBCTable jdbcTable) {
    // Spark 4.1 added the additionalMetrics parameter; forward what the loaded table reports.
    super(identifier, jdbcTable.schema(), jdbcTable.jdbcOptions(), jdbcTable.additionalMetrics());
  }

  static JDBCTable withReaderSchema(
      Identifier identifier, JDBCOptions schemaOptions, JDBCOptions physicalOptions) {
    // Match JDBCTableCatalog.loadTable by timing only schema discovery on the open connection.
    return JdbcUtils.withConnection(
        physicalOptions,
        connection -> {
          SQLMetric fetchTime =
              JdbcUtils.createSchemaFetchMetric(SparkSession.active().sparkContext());
          StructType schema =
              SQLMetrics.withTimingNs(
                  fetchTime, () -> JDBCRDD.resolveTable(schemaOptions, connection));
          return new JDBCTable(
              identifier,
              schema,
              physicalOptions,
              new HashMap<String, SQLMetric>().updated(JDBCRelation.schemaFetchKey(), fetchTime));
        });
  }
}
