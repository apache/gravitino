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

import com.google.common.annotations.VisibleForTesting;
import org.apache.gravitino.spark.connector.authorization.GravitinoAuthorizationSparkSessionExtensions;
import org.apache.gravitino.spark.connector.catalog.SparkCatalogKind;
import org.apache.gravitino.spark.connector.glue.GravitinoGlueCatalogSpark35;
import org.apache.gravitino.spark.connector.hive.GravitinoHiveCatalogSpark35;
import org.apache.gravitino.spark.connector.jdbc.GravitinoJdbcCatalogSpark35;
import org.apache.gravitino.spark.connector.jdbc.doris.GravitinoDorisCatalogSpark35;
import org.apache.gravitino.spark.connector.jdbc.postgresql.GravitinoPostgreSqlCatalogSpark35;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.ExecutorPlugin;
import org.apache.spark.api.plugin.SparkPlugin;

/**
 * The entrypoint for Apache Gravitino Spark connector on Spark 3.5.
 *
 * <p>Every supported Spark version has a class of this name in this package, which is what users
 * name in {@code spark.plugins}. Each one binds the classes its own Spark version needs. Adapters
 * that link optional runtime interfaces are bound by name so unused catalogs do not prevent plugin
 * startup.
 */
public class GravitinoSparkPlugin implements SparkPlugin {

  /**
   * The Paimon catalog is the one binding that cannot be a class reference: the build takes its
   * Paimon dependency only under Scala 2.12 and excludes the Paimon package otherwise, so the class
   * is absent from the 2.13 jar. Resolved by presence below, and checked against the real class by
   * a test in that package, which the same build exclusion drops on 2.13.
   */
  @VisibleForTesting
  public static final String PAIMON_CATALOG =
      "org.apache.gravitino.spark.connector.paimon.GravitinoPaimonCatalogSpark35";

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
            .catalog(SparkCatalogKind.HIVE, GravitinoHiveCatalogSpark35.class)
            // Its ProcedureCatalog interface is supplied by the optional Iceberg runtime.
            .catalog(
                SparkCatalogKind.LAKEHOUSE_ICEBERG,
                "org.apache.gravitino.spark.connector.iceberg.GravitinoIcebergCatalogSpark35")
            .catalog(SparkCatalogKind.GLUE, GravitinoGlueCatalogSpark35.class)
            .catalog(SparkCatalogKind.JDBC, GravitinoJdbcCatalogSpark35.class)
            .catalog(SparkCatalogKind.DORIS, GravitinoDorisCatalogSpark35.class)
            .catalog(SparkCatalogKind.JDBC_POSTGRESQL, GravitinoPostgreSqlCatalogSpark35.class);
    if (SparkBindings.isPresent(PAIMON_CATALOG)) {
      builder.catalog(SparkCatalogKind.LAKEHOUSE_PAIMON, PAIMON_CATALOG);
    }
    return builder.build();
  }
}
