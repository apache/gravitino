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
package org.apache.gravitino.catalog.jdbc;

import static org.apache.gravitino.connector.BaseCatalog.CATALOG_BYPASS_PREFIX;
import static org.apache.gravitino.connector.PropertyEntry.booleanPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.integerPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.longOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringPropertyEntry;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.catalog.jdbc.config.JdbcConfig;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.utils.MapUtils;

public class JdbcCatalogPropertiesMetadata extends BaseCatalogPropertiesMetadata {

  private static final Map<String, PropertyEntry<?>> PROPERTIES_METADATA;

  private static final List<String> JDBC_PROPERTIES =
      ImmutableList.of(
          JdbcConfig.JDBC_URL.getKey(),
          JdbcConfig.JDBC_DATABASE.getKey(),
          JdbcConfig.JDBC_DRIVER.getKey(),
          JdbcConfig.USERNAME.getKey(),
          JdbcConfig.PASSWORD.getKey(),
          JdbcConfig.POOL_MIN_SIZE.getKey(),
          JdbcConfig.POOL_MAX_SIZE.getKey(),
          JdbcConfig.POOL_MAX_IDLE.getKey(),
          JdbcConfig.POOL_MAX_WAIT_MS.getKey(),
          JdbcConfig.TEST_ON_BORROW.getKey(),
          JdbcConfig.CONNECT_TIMEOUT_MS.getKey(),
          JdbcConfig.STATEMENT_TIMEOUT_SECONDS.getKey(),
          JdbcConfig.VERIFY_ON_CREATE.getKey());

  static {
    List<PropertyEntry<?>> propertyEntries =
        ImmutableList.of(
            stringPropertyEntry(
                JdbcConfig.JDBC_URL.getKey(),
                JdbcConfig.JDBC_URL.getDoc(),
                true /* required */,
                false /* immutable */,
                null /* defaultValue */,
                false /* hidden */,
                false /* reserved */),
            stringOptionalPropertyEntry(
                JdbcConfig.JDBC_DATABASE.getKey(),
                JdbcConfig.JDBC_DATABASE.getDoc(),
                false /* immutable */,
                null /* defaultValue */,
                false /* hidden */),
            stringPropertyEntry(
                JdbcConfig.JDBC_DRIVER.getKey(),
                JdbcConfig.JDBC_DRIVER.getDoc(),
                true /* required */,
                false /* immutable */,
                null /* defaultValue */,
                false /* hidden */,
                false /* reserved */),
            stringPropertyEntry(
                JdbcConfig.USERNAME.getKey(),
                JdbcConfig.USERNAME.getDoc(),
                true /* required */,
                false /* immutable */,
                null /* defaultValue */,
                false /* hidden */,
                false /* reserved */),
            stringPropertyEntry(
                JdbcConfig.PASSWORD.getKey(),
                JdbcConfig.PASSWORD.getDoc(),
                true /* required */,
                false /* immutable */,
                null /* defaultValue */,
                true /* hidden */,
                false /* reserved */),
            integerPropertyEntry(
                JdbcConfig.POOL_MIN_SIZE.getKey(),
                JdbcConfig.POOL_MIN_SIZE.getDoc(),
                false /* required */,
                false /* immutable */,
                JdbcConfig.POOL_MIN_SIZE.getDefaultValue(),
                false /* hidden */,
                false /* reserved */),
            integerPropertyEntry(
                JdbcConfig.POOL_MAX_SIZE.getKey(),
                JdbcConfig.POOL_MAX_SIZE.getDoc(),
                false /* required */,
                false /* immutable */,
                JdbcConfig.POOL_MAX_SIZE.getDefaultValue(),
                false /* hidden */,
                false /* reserved */),
            integerPropertyEntry(
                JdbcConfig.POOL_MAX_IDLE.getKey(),
                JdbcConfig.POOL_MAX_IDLE.getDoc(),
                false /* required */,
                false /* immutable */,
                JdbcConfig.POOL_MAX_IDLE.getDefaultValue(),
                false /* hidden */,
                false /* reserved */),
            longOptionalPropertyEntry(
                JdbcConfig.POOL_MAX_WAIT_MS.getKey(),
                JdbcConfig.POOL_MAX_WAIT_MS.getDoc(),
                false /* immutable */,
                JdbcConfig.POOL_MAX_WAIT_MS.getDefaultValue(),
                false /* hidden */),
            booleanPropertyEntry(
                JdbcConfig.TEST_ON_BORROW.getKey(),
                JdbcConfig.TEST_ON_BORROW.getDoc(),
                false /* required */,
                false /* immutable */,
                JdbcConfig.TEST_ON_BORROW.getDefaultValue(),
                false /* hidden */,
                false /* reserved */),
            longOptionalPropertyEntry(
                JdbcConfig.CONNECT_TIMEOUT_MS.getKey(),
                JdbcConfig.CONNECT_TIMEOUT_MS.getDoc(),
                false /* immutable */,
                JdbcConfig.CONNECT_TIMEOUT_MS.getDefaultValue(),
                false /* hidden */),
            integerPropertyEntry(
                JdbcConfig.STATEMENT_TIMEOUT_SECONDS.getKey(),
                JdbcConfig.STATEMENT_TIMEOUT_SECONDS.getDoc(),
                false /* required */,
                false /* immutable */,
                JdbcConfig.STATEMENT_TIMEOUT_SECONDS.getDefaultValue(),
                false /* hidden */,
                false /* reserved */),
            booleanPropertyEntry(
                JdbcConfig.VERIFY_ON_CREATE.getKey(),
                JdbcConfig.VERIFY_ON_CREATE.getDoc(),
                false /* required */,
                false /* immutable */,
                JdbcConfig.VERIFY_ON_CREATE.getDefaultValue(),
                false /* hidden */,
                false /* reserved */));
    PROPERTIES_METADATA =
        ImmutableMap.<String, PropertyEntry<?>>builder()
            .putAll(Maps.uniqueIndex(propertyEntries, PropertyEntry::getName))
            .build();
  }

  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return PROPERTIES_METADATA;
  }

  /**
   * Returns the effective JDBC settings used by validation and operation initialization.
   *
   * @param properties the catalog configuration
   * @return a new map with bypass prefixes removed and canonical JDBC properties taking precedence
   */
  public Map<String, String> jdbcProperties(Map<String, String> properties) {
    Map<String, String> result =
        Maps.newHashMap(MapUtils.getPrefixMap(properties, CATALOG_BYPASS_PREFIX));
    result.putAll(transformProperties(properties));
    return result;
  }

  public Map<String, String> transformProperties(Map<String, String> properties) {
    Map<String, String> result = Maps.newHashMap();
    properties.forEach(
        (key, value) -> {
          if (JDBC_PROPERTIES.contains(key)) {
            result.put(key, value);
          }
        });
    return result;
  }
}
