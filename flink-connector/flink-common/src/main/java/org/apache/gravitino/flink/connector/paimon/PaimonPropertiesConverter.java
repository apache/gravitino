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

package org.apache.gravitino.flink.connector.paimon;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonPropertiesUtils;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;

public class PaimonPropertiesConverter
    implements CatalogPropertiesConverter, SchemaAndTablePropertiesConverter {

  public static final PaimonPropertiesConverter INSTANCE = new PaimonPropertiesConverter();

  private PaimonPropertiesConverter() {}

  @Override
  public String transformPropertyToGravitinoCatalog(String configKey) {
    if (configKey.equalsIgnoreCase(PaimonConstants.METASTORE)) {
      return PaimonConstants.CATALOG_BACKEND;
    }
    return PaimonPropertiesUtils.PAIMON_CATALOG_CONFIG_TO_GRAVITINO.get(configKey);
  }

  @Override
  public String transformPropertyToFlinkCatalog(String configKey) {
    if (configKey.equals(PaimonConstants.CATALOG_BACKEND)) {
      return PaimonConstants.METASTORE;
    }
    return PaimonPropertiesUtils.GRAVITINO_CONFIG_TO_PAIMON.get(configKey);
  }

  /**
   * {@inheritDoc}
   *
   * <p>Several Gravitino properties can set Paimon's {@code catalog-key}. The precedence is {@code
   * flink.bypass.catalog-key}, then {@code gravitino.bypass.catalog-key}, then {@code
   * catalog-backend-name}.
   */
  @Override
  public Map<String, String> toFlinkCatalogProperties(Map<String, String> gravitinoProperties) {
    Map<String, String> flinkCatalogProperties =
        CatalogPropertiesConverter.super.toFlinkCatalogProperties(gravitinoProperties);
    String catalogKey =
        gravitinoProperties.getOrDefault(
            FLINK_PROPERTY_PREFIX + PaimonConstants.PAIMON_CATALOG_KEY,
            PaimonPropertiesUtils.toPaimonCatalogProperties(gravitinoProperties)
                .get(PaimonConstants.PAIMON_CATALOG_KEY));
    if (catalogKey != null) {
      flinkCatalogProperties.put(PaimonConstants.PAIMON_CATALOG_KEY, catalogKey);
    }
    return flinkCatalogProperties;
  }

  @Override
  public Map<String, String> toGravitinoTableProperties(Map<String, String> flinkProperties) {
    Map<String, String> properties = new HashMap<>(flinkProperties);
    properties.remove(PaimonConstants.BUCKET_KEY);
    properties.remove(PaimonConstants.BUCKET_NUM);
    return properties;
  }

  @Override
  public Map<String, String> toFlinkTableProperties(
      Map<String, String> flinkCatalogProperties,
      Map<String, String> gravitinoTableProperties,
      ObjectPath tablePath) {
    Map<String, String> properties = new HashMap<>(gravitinoTableProperties);
    // Strip bucket properties from raw table properties; Distribution is the single source
    // of truth and will be merged separately via fromGravitinoDistribution().
    properties.remove(PaimonConstants.BUCKET_KEY);
    properties.remove(PaimonConstants.BUCKET_NUM);
    return properties;
  }

  @Override
  public String getFlinkCatalogType() {
    return GravitinoPaimonCatalogFactoryOptions.IDENTIFIER;
  }
}
