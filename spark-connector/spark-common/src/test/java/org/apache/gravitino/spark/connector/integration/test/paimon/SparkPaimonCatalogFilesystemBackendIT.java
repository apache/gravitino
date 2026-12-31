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
package org.apache.gravitino.spark.connector.integration.test.paimon;

import com.google.common.collect.Maps;
import java.util.Arrays;
import java.util.Map;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.paimon.PaimonPropertiesConstants;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** This class use Apache Paimon FilesystemCatalog for backend catalog. */
@Tag("gravitino-docker-test")
public abstract class SparkPaimonCatalogFilesystemBackendIT extends SparkPaimonCatalogIT {

  @Test
  void testCatalogDisableAndReenableInSameSparkSession() {
    SparkSession session = getSparkSession();
    String name = getCatalogName();
    GravitinoMetalake metalake =
        client.loadMetalake(session.conf().get(GravitinoSparkConfig.GRAVITINO_METALAKE));
    String list = "SHOW CATALOGS LIKE '" + name + "'";
    Assertions.assertEquals(1L, session.sql(list).count());
    metalake.disableCatalog(name);
    try {
      Assertions.assertEquals(0L, session.sql(list).count());
      Assertions.assertTrue(Arrays.asList(metalake.listCatalogs()).contains(name));
    } finally {
      metalake.enableCatalog(name);
    }
    Assertions.assertEquals(1L, session.sql(list).count());
    Assertions.assertTrue(
        session.sql("SHOW NAMESPACES IN " + name).collectAsList().stream()
            .anyMatch(row -> getDefaultDatabase().equals(row.getString(0))));
  }

  @Override
  protected Map<String, String> getCatalogConfigs() {
    Map<String, String> catalogProperties = Maps.newHashMap();
    catalogProperties.put(
        PaimonPropertiesConstants.GRAVITINO_PAIMON_CATALOG_BACKEND,
        PaimonPropertiesConstants.PAIMON_CATALOG_BACKEND_FILESYSTEM);
    catalogProperties.put(PaimonPropertiesConstants.GRAVITINO_PAIMON_CATALOG_WAREHOUSE, warehouse);
    return catalogProperties;
  }

  @Test
  @Override
  protected void testCreateAndLoadSchema() {
    String testDatabaseName = suiteDatabaseName("t_create1");
    dropDatabaseIfExists(testDatabaseName);
    sql("CREATE DATABASE " + testDatabaseName + " WITH DBPROPERTIES (ID=001);");
    Map<String, String> databaseMeta = getDatabaseMetadata(testDatabaseName);
    // The database of the Paimon filesystem backend do not store any properties.
    Assertions.assertFalse(databaseMeta.containsKey("ID"));
  }

  @Test
  @Override
  protected void testAlterSchema() {
    String testDatabaseName = suiteDatabaseName("t_alter");
    dropDatabaseIfExists(testDatabaseName);
    sql("CREATE DATABASE " + testDatabaseName + " WITH DBPROPERTIES (ID=001);");
    Map<String, String> databaseMeta = getDatabaseMetadata(testDatabaseName);
    // The database of the Paimon filesystem backend do not store any properties.
    Assertions.assertFalse(databaseMeta.containsKey("ID"));

    // The Paimon filesystem backend do not support alter database operation.
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            sql(
                String.format(
                    "ALTER DATABASE %s SET DBPROPERTIES ('ID'='002')", testDatabaseName)));
  }
}
