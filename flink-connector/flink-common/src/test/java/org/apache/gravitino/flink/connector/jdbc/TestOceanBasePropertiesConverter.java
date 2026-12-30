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

package org.apache.gravitino.flink.connector.jdbc;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.gravitino.flink.connector.jdbc.mysql.MysqlPropertiesConverter;
import org.apache.gravitino.flink.connector.jdbc.oceanbase.OceanBasePropertiesConverter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestOceanBasePropertiesConverter extends AbstractJdbcPropertiesConverterTestSuite {

  @Override
  protected JdbcPropertiesConverter getConverter(Map<String, String> catalogOptions) {
    return OceanBasePropertiesConverter.INSTANCE;
  }

  @Test
  public void testGetFlinkCatalogTypeAndDefaultDriver() {
    Assertions.assertEquals(
        GravitinoJdbcCatalogFactoryOptions.OCEANBASE_IDENTIFIER,
        OceanBasePropertiesConverter.INSTANCE.getFlinkCatalogType());
    Assertions.assertEquals(
        "com.oceanbase.jdbc.Driver", OceanBasePropertiesConverter.INSTANCE.defaultDriverName());
  }

  @Override
  @Test
  public void testToGravitinoCatalogProperties() {
    Configuration configuration =
        Configuration.fromMap(
            ImmutableMap.of(
                JdbcPropertiesConstants.FLINK_JDBC_USER,
                username,
                JdbcPropertiesConstants.FLINK_JDBC_PASSWORD,
                password,
                JdbcPropertiesConstants.FLINK_JDBC_URL,
                flinkUrl,
                JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE,
                defaultDatabase));
    Map<String, String> properties =
        getConverter(catalogProperties).toGravitinoCatalogProperties(configuration);

    Assertions.assertEquals(username, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_USER));
    Assertions.assertEquals(
        password, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD));
    Assertions.assertEquals(flinkUrl, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_URL));
    Assertions.assertEquals(defaultDatabase, properties.get("flink.bypass.default-database"));
    Assertions.assertEquals(
        MysqlPropertiesConverter.INSTANCE.defaultDriverName(),
        properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER));
  }

  @Test
  public void testToGravitinoCatalogPropertiesWithOceanBaseUrl() {
    String oceanBaseUrl = "jdbc:oceanbase://192.168.1.1:2881/";
    Configuration configuration =
        Configuration.fromMap(
            ImmutableMap.of(
                JdbcPropertiesConstants.FLINK_JDBC_USER,
                username,
                JdbcPropertiesConstants.FLINK_JDBC_PASSWORD,
                password,
                JdbcPropertiesConstants.FLINK_JDBC_URL,
                oceanBaseUrl,
                JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE,
                defaultDatabase));
    Map<String, String> properties =
        getConverter(catalogProperties).toGravitinoCatalogProperties(configuration);

    Assertions.assertEquals(
        oceanBaseUrl, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_URL));
    Assertions.assertEquals(
        "com.oceanbase.jdbc.Driver", properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER));
  }

  @Test
  public void testToGravitinoCatalogPropertiesPreservesExplicitDriverForMysqlUrl() {
    String explicitDriver = "com.oceanbase.jdbc.Driver";
    Configuration configuration =
        Configuration.fromMap(
            ImmutableMap.of(
                JdbcPropertiesConstants.FLINK_JDBC_USER,
                username,
                JdbcPropertiesConstants.FLINK_JDBC_PASSWORD,
                password,
                JdbcPropertiesConstants.FLINK_JDBC_URL,
                flinkUrl,
                JdbcPropertiesConstants.FLINK_JDBC_DEFAULT_DATABASE,
                defaultDatabase,
                JdbcPropertiesConstants.FLINK_DRIVER,
                explicitDriver));
    Map<String, String> properties =
        getConverter(catalogProperties).toGravitinoCatalogProperties(configuration);

    Assertions.assertEquals(
        explicitDriver, properties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER));
  }

  @Test
  public void testToFlinkTablePropertiesWithOceanBaseUrl() {
    String schema = "myDatabase";
    String tableName = "myTable";
    String oceanBaseUrl = "jdbc:oceanbase://192.168.1.1:2881/" + schema;
    Map<String, String> oceanBaseCatalogProperties = new HashMap<>(catalogProperties);
    oceanBaseCatalogProperties.put(JdbcPropertiesConstants.GRAVITINO_JDBC_URL, oceanBaseUrl);

    Map<String, String> flinkCatalogProperties =
        getConverter(oceanBaseCatalogProperties)
            .toFlinkCatalogProperties(oceanBaseCatalogProperties);
    Assertions.assertEquals(
        "jdbc:oceanbase://192.168.1.1:2881/",
        flinkCatalogProperties.get(JdbcPropertiesConstants.FLINK_JDBC_URL));

    Map<String, String> tableProperties =
        getConverter(oceanBaseCatalogProperties)
            .toFlinkTableProperties(
                flinkCatalogProperties, ImmutableMap.of(), new ObjectPath(schema, tableName));

    Assertions.assertEquals(
        oceanBaseUrl, tableProperties.get(JdbcPropertiesConstants.FLINK_JDBC_TABLE_DATABASE_URL));
    Assertions.assertEquals(
        tableName, tableProperties.get(JdbcPropertiesConstants.FLINK_JDBC_TABLE_NAME));
  }

  @Test
  public void testToFlinkTablePropertiesWithMysqlCompatibleUrl() {
    String schema = "myDatabase";
    String tableName = "myTable";
    Map<String, String> flinkCatalogProperties =
        getConverter(catalogProperties).toFlinkCatalogProperties(catalogProperties);
    Map<String, String> tableProperties =
        getConverter(catalogProperties)
            .toFlinkTableProperties(
                flinkCatalogProperties, ImmutableMap.of(), new ObjectPath(schema, tableName));

    Assertions.assertEquals(
        flinkUrl + schema,
        tableProperties.get(JdbcPropertiesConstants.FLINK_JDBC_TABLE_DATABASE_URL));
    Assertions.assertEquals(
        tableName, tableProperties.get(JdbcPropertiesConstants.FLINK_JDBC_TABLE_NAME));
  }

  @Test
  public void testToFlinkTablePropertiesWithBypassBaseUrl() {
    Map<String, String> expectedTableUrls =
        ImmutableMap.of(
            "jdbc:oceanbase://127.0.0.1:2881/", "jdbc:oceanbase://127.0.0.1:2881/db1",
            "jdbc:oceanbase://127.0.0.1:2881", "jdbc:oceanbase://127.0.0.1:2881/db1",
            "jdbc:oceanbase://127.0.0.1:2881/db0", "jdbc:oceanbase://127.0.0.1:2881/db1",
            "jdbc:oceanbase://127.0.0.1:2881/db0?useSSL=false",
                "jdbc:oceanbase://127.0.0.1:2881/db1?useSSL=false");
    for (Map.Entry<String, String> entry : expectedTableUrls.entrySet()) {
      Map<String, String> catalogPropertiesWithBypassUrl = new HashMap<>(catalogProperties);
      catalogPropertiesWithBypassUrl.put("flink.bypass.base-url", entry.getKey());
      Map<String, String> flinkCatalogProperties =
          getConverter(catalogPropertiesWithBypassUrl)
              .toFlinkCatalogProperties(catalogPropertiesWithBypassUrl);
      Map<String, String> tableProperties =
          getConverter(catalogPropertiesWithBypassUrl)
              .toFlinkTableProperties(
                  flinkCatalogProperties, ImmutableMap.of(), new ObjectPath("db1", "t"));

      Assertions.assertEquals(
          entry.getValue(),
          tableProperties.get(JdbcPropertiesConstants.FLINK_JDBC_TABLE_DATABASE_URL),
          entry.getKey());
    }
  }
}
