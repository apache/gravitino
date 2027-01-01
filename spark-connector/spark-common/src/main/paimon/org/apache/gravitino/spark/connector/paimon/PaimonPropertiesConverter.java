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

package org.apache.gravitino.spark.connector.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonPropertiesUtils;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.paimon.spark.SparkSource;
import org.apache.spark.sql.connector.catalog.TableCatalog;

public class PaimonPropertiesConverter implements PropertiesConverter {

  // The Gravitino Hive backend uses Paimon 1.2, even when Spark uses a newer Paimon runtime.
  private static final Set<String> HIVE_FORMATS = ImmutableSet.of("orc", "parquet", "csv", "json");

  public static class PaimonPropertiesConverterHolder {
    private static final PaimonPropertiesConverter INSTANCE = new PaimonPropertiesConverter();
  }

  private PaimonPropertiesConverter() {}

  public static PaimonPropertiesConverter getInstance() {
    return PaimonPropertiesConverter.PaimonPropertiesConverterHolder.INSTANCE;
  }

  @Override
  public Map<String, String> toSparkCatalogProperties(Map<String, String> properties) {
    Preconditions.checkArgument(properties != null, "Paimon Catalog properties should not be null");
    Map<String, String> all = PaimonPropertiesUtils.toPaimonCatalogProperties(properties);
    String catalogBackend = all.remove(PaimonPropertiesConstants.GRAVITINO_PAIMON_CATALOG_BACKEND);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(catalogBackend),
        String.format(
            "%s should not be empty", PaimonPropertiesConstants.GRAVITINO_PAIMON_CATALOG_BACKEND));
    all.put(PaimonPropertiesConstants.PAIMON_CATALOG_METASTORE, catalogBackend);
    return all;
  }

  @Override
  public Map<String, String> toGravitinoTableProperties(Map<String, String> properties) {
    HashMap<String, String> gravitinoTableProperties = new HashMap<>(properties);
    // The owner property of Paimon is a reserved property, so we need to remove it.
    gravitinoTableProperties.remove(PaimonConstants.OWNER);
    return gravitinoTableProperties;
  }

  @Override
  public Map<String, String> toSparkTableProperties(Map<String, String> properties) {
    return new HashMap<>(properties);
  }

  /**
   * Converts the Spark table properties of a table created in a Paimon catalog with the Hive
   * backend, the only Paimon backend that can create format tables. It follows Paimon's own
   * SparkCatalog when both the Spark runtime and the Gravitino Hive backend support the format. A
   * format supported only by the Spark runtime is rejected before contacting the server. An
   * unrecognized provider, "paimon", or an absent provider keeps a Paimon table. LOCATION becomes
   * the Paimon table path. Other backends keep the properties as they are.
   *
   * @param properties the Spark table properties, already converted by {@link
   *     #toGravitinoTableProperties(Map)}.
   * @return the table properties to pass to the Hive backend.
   */
  Map<String, String> toHiveBackendTableProperties(Map<String, String> properties) {
    Map<String, String> tableProperties = new HashMap<>(properties);
    String provider = tableProperties.remove(TableCatalog.PROP_PROVIDER);
    if (StringUtils.isNotBlank(provider)
        && !PaimonPropertiesConstants.PAIMON_PROVIDER.equalsIgnoreCase(provider)
        && SparkSource.FORMAT_NAMES().contains(provider.toLowerCase(Locale.ROOT))) {
      tableProperties.put(
          PaimonPropertiesConstants.PAIMON_TABLE_TYPE,
          PaimonPropertiesConstants.PAIMON_TABLE_TYPE_FORMAT_TABLE);
      tableProperties.put(
          PaimonPropertiesConstants.PAIMON_FILE_FORMAT, provider.toLowerCase(Locale.ROOT));
    }
    String format = tableProperties.get(PaimonPropertiesConstants.PAIMON_FILE_FORMAT);
    // Let the Hive backend use its default when file.format is absent.
    if (format != null
        && PaimonPropertiesConstants.PAIMON_TABLE_TYPE_FORMAT_TABLE.equals(
            tableProperties.get(PaimonPropertiesConstants.PAIMON_TABLE_TYPE))
        && !HIVE_FORMATS.contains(format.toLowerCase(Locale.ROOT))) {
      throw new UnsupportedOperationException(
          "Gravitino's Paimon Hive backend does not support format " + format);
    }
    String location = tableProperties.remove(TableCatalog.PROP_LOCATION);
    if (StringUtils.isNotBlank(location)) {
      tableProperties.put(PaimonPropertiesConstants.PAIMON_TABLE_LOCATION, location);
    }
    // Spark marks a table with a LOCATION as external; Paimon decides that from the path itself.
    tableProperties.remove(TableCatalog.PROP_EXTERNAL);
    return tableProperties;
  }
}
