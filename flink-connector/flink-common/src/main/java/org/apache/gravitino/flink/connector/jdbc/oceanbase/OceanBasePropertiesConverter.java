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

import org.apache.gravitino.flink.connector.jdbc.GravitinoJdbcCatalogFactoryOptions;
import org.apache.gravitino.flink.connector.jdbc.JdbcPropertiesConverter;

/**
 * Property converter for OceanBase JDBC catalogs in MySQL-compatible mode, reusing the shared
 * {@link JdbcPropertiesConverter} behavior.
 */
public class OceanBasePropertiesConverter extends JdbcPropertiesConverter {

  /** Singleton instance of {@link OceanBasePropertiesConverter}. */
  public static final OceanBasePropertiesConverter INSTANCE = new OceanBasePropertiesConverter();

  private OceanBasePropertiesConverter() {}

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
}
