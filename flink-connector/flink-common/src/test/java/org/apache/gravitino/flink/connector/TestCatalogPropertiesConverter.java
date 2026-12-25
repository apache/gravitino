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

package org.apache.gravitino.flink.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.gravitino.catalog.hive.HiveConstants;
import org.apache.gravitino.flink.connector.hive.HiveCatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.iceberg.IcebergPropertiesConverter;
import org.apache.gravitino.flink.connector.jdbc.JdbcPropertiesConstants;
import org.apache.gravitino.flink.connector.jdbc.mysql.MysqlPropertiesConverter;
import org.apache.gravitino.flink.connector.jdbc.postgresql.PostgresqlPropertiesConverter;
import org.apache.gravitino.flink.connector.paimon.PaimonPropertiesConverter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestCatalogPropertiesConverter {

  private static final String TYPE = CommonCatalogOptions.CATALOG_TYPE.key();
  private static final String TEST_CATALOG_TYPE = "test-catalog";
  private static final String FLINK_KEY = "flink-key";
  private static final String GRAVITINO_KEY = "gravitino-key";
  private static final String BYPASS_KEY =
      CatalogPropertiesConverter.FLINK_PROPERTY_PREFIX + FLINK_KEY;
  private static final String NO_COUNTERPART = "not-a-catalog-property";
  private static final String FROM_GRAVITINO = "from-Gravitino";
  private static final String FROM_BYPASS = "from-bypass";

  /** Maps one Gravitino key to one Flink key; no other key has a counterpart. */
  private static final CatalogPropertiesConverter CONVERTER =
      new CatalogPropertiesConverter() {

        @Override
        public String transformPropertyToGravitinoCatalog(String configKey) {
          return FLINK_KEY.equals(configKey) ? GRAVITINO_KEY : null;
        }

        @Override
        public String transformPropertyToFlinkCatalog(String configKey) {
          return GRAVITINO_KEY.equals(configKey) ? FLINK_KEY : null;
        }

        @Override
        public String getFlinkCatalogType() {
          return TEST_CATALOG_TYPE;
        }
      };

  @Test
  void testABypassPropertyReplacesTheTransformedOneWhateverTheOrder() {
    for (Map<String, String> stored :
        storedInEveryOrder(ImmutableMap.of(), GRAVITINO_KEY, BYPASS_KEY)) {
      Map<String, String> flinkProperties = CONVERTER.toFlinkCatalogProperties(stored);

      // The message names the keys in the order of the map, which shows which order failed.
      assertEquals(FROM_BYPASS, flinkProperties.get(FLINK_KEY), stored.keySet().toString());
    }
  }

  @Test
  void testTheFlinkCatalogTypeIsTheOneOfTheConverter() {
    Map<String, String> flinkProperties =
        CONVERTER.toFlinkCatalogProperties(
            ImmutableMap.of(
                CatalogPropertiesConverter.FLINK_PROPERTY_PREFIX + TYPE, "another-type"));

    assertEquals(Collections.singletonMap(TYPE, TEST_CATALOG_TYPE), flinkProperties);
  }

  @Test
  void testAPropertyWithoutAFlinkCounterpartIsNotGivenToTheCatalog() {
    Map<String, String> flinkProperties =
        CONVERTER.toFlinkCatalogProperties(
            ImmutableMap.of(NO_COUNTERPART, FROM_GRAVITINO, GRAVITINO_KEY, FROM_GRAVITINO));

    assertEquals(
        ImmutableMap.of(FLINK_KEY, FROM_GRAVITINO, TYPE, TEST_CATALOG_TYPE), flinkProperties);
  }

  @Test
  void testABypassPropertyIsPassedOnWithThePrefixRemoved() {
    Map<String, String> flinkProperties =
        CONVERTER.toFlinkCatalogProperties(
            ImmutableMap.of(
                NO_COUNTERPART,
                FROM_GRAVITINO,
                CatalogPropertiesConverter.FLINK_PROPERTY_PREFIX + NO_COUNTERPART,
                FROM_BYPASS));

    assertEquals(
        ImmutableMap.of(NO_COUNTERPART, FROM_BYPASS, TYPE, TEST_CATALOG_TYPE), flinkProperties);
  }

  @ParameterizedTest(name = "{0} gets the value of the bypass property")
  @MethodSource("converters")
  void testABypassPropertyReplacesTheTransformedOneForEveryConverter(
      String converterName,
      CatalogPropertiesConverter converter,
      String gravitinoKey,
      Map<String, String> otherProperties) {
    String flinkKey = converter.transformPropertyToFlinkCatalog(gravitinoKey);
    assertNotNull(flinkKey, converterName);
    String bypassKey = CatalogPropertiesConverter.FLINK_PROPERTY_PREFIX + flinkKey;

    for (Map<String, String> stored :
        storedInEveryOrder(otherProperties, gravitinoKey, bypassKey)) {
      Map<String, String> flinkProperties = converter.toFlinkCatalogProperties(stored);

      assertEquals(
          FROM_BYPASS, flinkProperties.get(flinkKey), converterName + " " + stored.keySet());
    }
  }

  @ParameterizedTest(name = "{0} does not get a property without a Flink counterpart")
  @MethodSource("converters")
  void testAPropertyWithoutAFlinkCounterpartIsNotGivenToTheCatalogByAnyConverter(
      String converterName,
      CatalogPropertiesConverter converter,
      String gravitinoKey,
      Map<String, String> otherProperties) {
    Map<String, String> stored = new HashMap<>(otherProperties);
    stored.put(gravitinoKey, FROM_GRAVITINO);
    stored.put(NO_COUNTERPART, "a-value");

    // No converter throws for a key that it does not know.
    assertNull(converter.transformPropertyToFlinkCatalog(NO_COUNTERPART), converterName);
    assertFalse(
        converter.toFlinkCatalogProperties(stored).containsKey(NO_COUNTERPART), converterName);
  }

  /**
   * Every converter of the connector, a Gravitino key that it transforms, and what else it needs.
   */
  static Stream<Arguments> converters() {
    return Stream.of(
        Arguments.of(
            "hive",
            new HiveCatalogPropertiesConverter(),
            HiveConstants.METASTORE_URIS,
            ImmutableMap.of()),
        Arguments.of("iceberg", IcebergPropertiesConverter.INSTANCE, "uri", ImmutableMap.of()),
        Arguments.of("paimon", PaimonPropertiesConverter.INSTANCE, "warehouse", ImmutableMap.of()),
        Arguments.of(
            "mysql",
            MysqlPropertiesConverter.INSTANCE,
            JdbcPropertiesConstants.GRAVITINO_JDBC_USER,
            ImmutableMap.of(
                JdbcPropertiesConstants.GRAVITINO_JDBC_URL, "jdbc:mysql://localhost:3306/db")),
        Arguments.of(
            "postgresql",
            PostgresqlPropertiesConverter.INSTANCE,
            JdbcPropertiesConstants.GRAVITINO_JDBC_USER,
            ImmutableMap.of(
                JdbcPropertiesConstants.GRAVITINO_JDBC_URL,
                "jdbc:postgresql://localhost:5432/db")));
  }

  /**
   * Returns the stored properties three times: with the Gravitino property listed first, with the
   * bypass property listed first, and in a HashMap, which is what GravitinoCatalogStore hands to
   * the converter.
   */
  private static List<Map<String, String>> storedInEveryOrder(
      Map<String, String> otherProperties, String gravitinoKey, String bypassKey) {
    Map<String, String> gravitinoFirst = new LinkedHashMap<>(otherProperties);
    gravitinoFirst.put(gravitinoKey, FROM_GRAVITINO);
    gravitinoFirst.put(bypassKey, FROM_BYPASS);
    Map<String, String> bypassFirst = new LinkedHashMap<>(otherProperties);
    bypassFirst.put(bypassKey, FROM_BYPASS);
    bypassFirst.put(gravitinoKey, FROM_GRAVITINO);
    return Arrays.asList(gravitinoFirst, bypassFirst, new HashMap<>(gravitinoFirst));
  }
}
