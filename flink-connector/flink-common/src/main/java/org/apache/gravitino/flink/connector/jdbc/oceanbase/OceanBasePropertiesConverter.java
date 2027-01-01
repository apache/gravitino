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

package org.apache.gravitino.flink.connector.jdbc.oceanbase;

import java.util.Locale;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.gravitino.flink.connector.jdbc.GravitinoJdbcCatalogFactoryOptions;
import org.apache.gravitino.flink.connector.jdbc.JdbcPropertiesConstants;
import org.apache.gravitino.flink.connector.jdbc.JdbcPropertiesConverter;
import org.apache.gravitino.flink.connector.jdbc.mysql.MysqlPropertiesConverter;

/**
 * Property converter for OceanBase JDBC catalogs in MySQL-compatible mode, reusing the shared
 * {@link JdbcPropertiesConverter} behavior.
 */
public class OceanBasePropertiesConverter extends JdbcPropertiesConverter {

  private static final String MYSQL_JDBC_URL_PREFIX = "jdbc:mysql://";

  /** Singleton instance of {@link OceanBasePropertiesConverter}. */
  public static final OceanBasePropertiesConverter INSTANCE = new OceanBasePropertiesConverter();

  private OceanBasePropertiesConverter() {}

  /** {@inheritDoc} */
  @Override
  public Map<String, String> toGravitinoCatalogProperties(Configuration flinkConf) {
    Map<String, String> gravitinoCatalogProperties = super.toGravitinoCatalogProperties(flinkConf);
    if (!flinkConf.toMap().containsKey(JdbcPropertiesConstants.FLINK_DRIVER)) {
      String jdbcUrl = gravitinoCatalogProperties.get(JdbcPropertiesConstants.GRAVITINO_JDBC_URL);
      if (isMysqlJdbcUrl(jdbcUrl)) {
        gravitinoCatalogProperties.put(
            JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER,
            MysqlPropertiesConverter.INSTANCE.defaultDriverName());
      }
    }
    return gravitinoCatalogProperties;
  }

  /** {@inheritDoc} */
  @Override
  public String defaultDriverName() {
    return "com.oceanbase.jdbc.Driver";
  }

  /** {@inheritDoc} */
  @Override
  public String getFlinkCatalogType() {
    return GravitinoJdbcCatalogFactoryOptions.OCEANBASE_IDENTIFIER;
  }

  private static boolean isMysqlJdbcUrl(String jdbcUrl) {
    return jdbcUrl != null && jdbcUrl.toLowerCase(Locale.ROOT).startsWith(MYSQL_JDBC_URL_PREFIX);
  }
}
