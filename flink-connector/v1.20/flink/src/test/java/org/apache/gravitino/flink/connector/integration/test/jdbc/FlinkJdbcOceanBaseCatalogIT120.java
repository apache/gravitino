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

package org.apache.gravitino.flink.connector.integration.test.jdbc;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.types.Row;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.flink.connector.integration.test.FlinkEnvIT;
import org.apache.gravitino.flink.connector.jdbc.JdbcPropertiesConstants;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.container.OceanBaseContainer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("gravitino-docker-test")
public class FlinkJdbcOceanBaseCatalogIT120 extends FlinkEnvIT {

  private static final String CATALOG_NAME = "test_flink_jdbc_oceanbase_catalog";
  private static final String OCEANBASE_DRIVER = "com.oceanbase.jdbc.Driver";

  private String oceanBaseUrl;
  private String oceanBaseUsername;
  private String oceanBasePassword;
  private Catalog catalog;

  @Override
  protected String getProvider() {
    return "jdbc-oceanbase";
  }

  @Override
  protected void initCatalogEnv() throws Exception {
    ContainerSuite containerSuite = ContainerSuite.getInstance();
    containerSuite.startOceanBaseContainer();
    OceanBaseContainer container = containerSuite.getOceanBaseContainer();
    oceanBaseUrl =
        String.format(
            "jdbc:oceanbase://%s:%d",
            container.getContainerIpAddress(), OceanBaseContainer.OCEANBASE_PORT);
    oceanBaseUsername = container.getUsername();
    oceanBasePassword = container.getPassword();

    Preconditions.checkArgument(metalake != null, "metalake is null");
    catalog =
        metalake.createCatalog(
            CATALOG_NAME,
            Catalog.Type.RELATIONAL,
            getProvider(),
            null,
            ImmutableMap.of(
                JdbcPropertiesConstants.GRAVITINO_JDBC_USER,
                oceanBaseUsername,
                JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD,
                oceanBasePassword,
                JdbcPropertiesConstants.GRAVITINO_JDBC_URL,
                oceanBaseUrl,
                JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER,
                OCEANBASE_DRIVER));
  }

  @AfterAll
  void oceanBaseStop() {
    if (metalake != null && metalake.catalogExists(CATALOG_NAME)) {
      metalake.dropCatalog(CATALOG_NAME, true);
    }
  }

  @Test
  public void testDiscoverWriteAndReadWithThreePartIdentifier() throws Exception {
    String schemaName = "test_oceanbase_flink_rw";
    String tableName = "items";
    String threePartTableName = CATALOG_NAME + "." + schemaName + "." + tableName;

    try (Connection connection =
            DriverManager.getConnection(oceanBaseUrl, oceanBaseUsername, oceanBasePassword);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE IF NOT EXISTS " + schemaName);
      statement.execute(
          "CREATE TABLE "
              + schemaName
              + "."
              + tableName
              + " (id INT PRIMARY KEY, name VARCHAR(64))");
    }

    try {
      tableEnv.useCatalog(CATALOG_NAME);

      List<String> databases =
          Lists.newArrayList(sql("SHOW DATABASES").collect()).stream()
              .map(row -> String.valueOf(row.getField(0)))
              .collect(Collectors.toList());
      Assertions.assertTrue(
          databases.contains(schemaName),
          "Expected OceanBase schema to be discovered in Flink: " + databases);

      List<String> tables =
          Lists.newArrayList(sql("SHOW TABLES IN %s", schemaName).collect()).stream()
              .map(row -> String.valueOf(row.getField(0)))
              .collect(Collectors.toList());
      Assertions.assertTrue(
          tables.contains(tableName),
          "Expected OceanBase table to be discovered in Flink: " + tables);

      sql("INSERT INTO %s VALUES (1, 'alice'), (2, 'bob')", threePartTableName).await();

      List<Row> rows =
          Lists.newArrayList(
              sql("SELECT id, name FROM %s ORDER BY id", threePartTableName).collect());
      Assertions.assertEquals(List.of(Row.of(1, "alice"), Row.of(2, "bob")), rows);
    } finally {
      if (catalog != null && catalog.asSchemas().schemaExists(schemaName)) {
        catalog.asSchemas().dropSchema(schemaName, true);
      }
    }
  }
}
