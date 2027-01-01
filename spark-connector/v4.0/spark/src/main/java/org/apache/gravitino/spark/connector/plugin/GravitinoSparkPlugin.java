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

package org.apache.gravitino.spark.connector.plugin;

import org.apache.gravitino.spark.connector.authorization.GravitinoAuthorizationSparkSessionExtensions;
import org.apache.gravitino.spark.connector.catalog.SparkCatalogKind;
import org.apache.gravitino.spark.connector.glue.GravitinoGlueCatalogSpark40;
import org.apache.gravitino.spark.connector.hive.GravitinoHiveCatalogSpark40;
import org.apache.gravitino.spark.connector.iceberg.GravitinoIcebergCatalogSpark40;
import org.apache.gravitino.spark.connector.jdbc.GravitinoJdbcCatalogSpark40;
import org.apache.gravitino.spark.connector.jdbc.postgresql.GravitinoPostgreSqlCatalogSpark40;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.ExecutorPlugin;
import org.apache.spark.api.plugin.SparkPlugin;

/**
 * The entrypoint for Apache Gravitino Spark connector on Spark 4.0.
 *
 * <p>Bind Paimon only when the optional runtime is present on the Spark classpath.
 */
public class GravitinoSparkPlugin implements SparkPlugin {

  private static final String PAIMON_CATALOG =
      "org.apache.gravitino.spark.connector.paimon.GravitinoPaimonCatalogSpark40";

  @Override
  public DriverPlugin driverPlugin() {
    return new GravitinoDriverPlugin(bindings());
  }

  @Override
  public ExecutorPlugin executorPlugin() {
    return null;
  }

  private static SparkBindings bindings() {
    SparkBindings.Builder builder =
        SparkBindings.builder()
            .authorizationExtension(GravitinoAuthorizationSparkSessionExtensions.class)
            .catalog(SparkCatalogKind.HIVE, GravitinoHiveCatalogSpark40.class)
            .catalog(SparkCatalogKind.LAKEHOUSE_ICEBERG, GravitinoIcebergCatalogSpark40.class)
            .catalog(SparkCatalogKind.GLUE, GravitinoGlueCatalogSpark40.class)
            .catalog(SparkCatalogKind.JDBC, GravitinoJdbcCatalogSpark40.class)
            .catalog(SparkCatalogKind.JDBC_POSTGRESQL, GravitinoPostgreSqlCatalogSpark40.class);
    if (SparkBindings.isPresent(PAIMON_CATALOG)) {
      builder.catalog(SparkCatalogKind.LAKEHOUSE_PAIMON, PAIMON_CATALOG);
    }
    return builder.build();
  }
}
