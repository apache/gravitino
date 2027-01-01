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
package org.apache.gravitino.catalog.mysql;

import static org.apache.gravitino.catalog.PropertiesMetadataHelpers.checkValueFormat;
import static org.apache.gravitino.connector.PropertyEntry.enumImmutablePropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.integerOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringReservedPropertyEntry;

import com.google.common.base.Preconditions;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.collections4.BidiMap;
import org.apache.commons.collections4.bidimap.TreeBidiMap;
import org.apache.gravitino.catalog.jdbc.JdbcTablePropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

public class MysqlTablePropertiesMetadata extends JdbcTablePropertiesMetadata {
  public static final String GRAVITINO_ENGINE_KEY = MysqlConstants.GRAVITINO_ENGINE_KEY;
  public static final String MYSQL_ENGINE_KEY = MysqlConstants.MYSQL_ENGINE_KEY;
  public static final String GRAVITINO_AUTO_INCREMENT_OFFSET_KEY =
      MysqlConstants.GRAVITINO_AUTO_INCREMENT_OFFSET_KEY;
  public static final String MYSQL_AUTO_INCREMENT_OFFSET_KEY =
      MysqlConstants.MYSQL_AUTO_INCREMENT_OFFSET_KEY;

  /** Gravitino property for the table's default character set. */
  public static final String DEFAULT_CHARSET = "default-charset";

  /** Gravitino property for the table's default collation. */
  public static final String DEFAULT_COLLATION = "default-collation";

  /** MySQL table option for the default character set. */
  public static final String MYSQL_DEFAULT_CHARSET = "DEFAULT CHARACTER SET";

  /** MySQL table option for the default collation. */
  public static final String MYSQL_DEFAULT_COLLATION = "COLLATE";

  private static final Map<String, PropertyEntry<?>> PROPERTIES_METADATA =
      createPropertiesMetadata();

  public static final BidiMap<String, String> GRAVITINO_CONFIG_TO_MYSQL =
      createGravitinoConfigToMysql();

  private static BidiMap<String, String> createGravitinoConfigToMysql() {
    BidiMap<String, String> map = new TreeBidiMap<>();
    map.put(GRAVITINO_ENGINE_KEY, MYSQL_ENGINE_KEY);
    map.put(GRAVITINO_AUTO_INCREMENT_OFFSET_KEY, MYSQL_AUTO_INCREMENT_OFFSET_KEY);
    map.put(DEFAULT_CHARSET, MYSQL_DEFAULT_CHARSET);
    map.put(DEFAULT_COLLATION, MYSQL_DEFAULT_COLLATION);
    return map;
  }

  private static Map<String, PropertyEntry<?>> createPropertiesMetadata() {
    Map<String, PropertyEntry<?>> map = new HashMap<>();
    map.put(COMMENT_KEY, stringReservedPropertyEntry(COMMENT_KEY, "The table comment", true));
    map.put(
        GRAVITINO_ENGINE_KEY,
        enumImmutablePropertyEntry(
            GRAVITINO_ENGINE_KEY,
            "The table engine",
            false,
            ENGINE.class,
            ENGINE.INNODB,
            false,
            false));
    // auto_increment properties can only be specified when creating and cannot be
    // modified.
    map.put(
        GRAVITINO_AUTO_INCREMENT_OFFSET_KEY,
        integerOptionalPropertyEntry(
            GRAVITINO_AUTO_INCREMENT_OFFSET_KEY,
            "The table auto increment offset",
            true,
            null,
            false));
    map.put(
        DEFAULT_CHARSET,
        stringOptionalPropertyEntry(
            DEFAULT_CHARSET, "The default character set of the table", false, null, false));
    map.put(
        DEFAULT_COLLATION,
        stringOptionalPropertyEntry(
            DEFAULT_COLLATION, "The default collation of the table", false, null, false));
    return Collections.unmodifiableMap(map);
  }

  public enum ENGINE {
    NDBCLUSTER("ndbcluster"),
    FEDERATED("FEDERATED"),
    MEMORY("MEMORY"),
    INNODB("InnoDB"),
    PERFORMANCE_SCHEMA("PERFORMANCE_SCHEMA"),
    MYISAM("MyISAM"),
    NDBINFO("ndbinfo"),
    MRG_MYISAM("MRG_MYISAM"),
    BLACKHOLE("BLACKHOLE"),
    CSV("CSV"),
    ARCHIVE("ARCHIVE");

    private final String value;

    ENGINE(String value) {
      this.value = value;
    }

    public String getValue() {
      return this.value;
    }
  }

  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return PROPERTIES_METADATA;
  }

  @Override
  public Map<String, String> transformToJdbcProperties(Map<String, String> properties) {
    Map<String, String> result = new HashMap<>();
    properties.forEach(
        (key, value) -> {
          Preconditions.checkArgument(
              containsProperty(key),
              "Unsupported MySQL table property: %s. Supported properties: %s",
              key,
              String.join(", ", GRAVITINO_CONFIG_TO_MYSQL.keySet()));
          if (GRAVITINO_CONFIG_TO_MYSQL.containsKey(key)) {
            // A null value represents RemoveProperty in JdbcCatalogOperations. Non-SQL metadata,
            // such as the internal identifier and credential settings, must not become options.
            result.put(
                GRAVITINO_CONFIG_TO_MYSQL.get(key),
                value == null ? null : validateAndEncode(getPropertyEntry(key), value));
          }
        });
    return Collections.unmodifiableMap(result);
  }

  @Override
  public Map<String, String> convertFromJdbcProperties(Map<String, String> properties) {
    BidiMap<String, String> mysqlConfigToGravitino = GRAVITINO_CONFIG_TO_MYSQL.inverseBidiMap();
    return Collections.unmodifiableMap(
        new HashMap<String, String>() {
          {
            properties.forEach(
                (key, value) -> {
                  if (mysqlConfigToGravitino.containsKey(key)) {
                    put(mysqlConfigToGravitino.get(key), value);
                  }
                });
          }
        });
  }

  private static <T> String validateAndEncode(PropertyEntry<T> entry, String value) {
    if (DEFAULT_CHARSET.equals(entry.getName()) || DEFAULT_COLLATION.equals(entry.getName())) {
      Preconditions.checkArgument(
          value.matches("[A-Za-z0-9_]+"), "Invalid MySQL character set or collation: %s", value);
      return value;
    }
    T decoded = checkValueFormat(entry.getName(), value, entry::decode);
    if (decoded instanceof ENGINE) {
      return ((ENGINE) decoded).getValue();
    }
    return entry.getEncoder().apply(decoded);
  }
}
