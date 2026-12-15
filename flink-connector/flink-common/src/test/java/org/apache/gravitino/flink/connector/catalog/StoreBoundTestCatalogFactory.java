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

package org.apache.gravitino.flink.connector.catalog;

import java.util.Collections;
import java.util.Set;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.DefaultPartitionConverter;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.flink.connector.utils.FactoryUtils;

/**
 * Test-only {@link BaseCatalogFactory} returning a {@link BaseCatalog} backed by an in-memory
 * native catalog so Flink's catalog store loading path can be exercised in unit tests.
 */
public class StoreBoundTestCatalogFactory implements BaseCatalogFactory {

  public static final String IDENTIFIER = "gravitino-test-store-bound";
  public static final String PROVIDER = "test-store-bound";

  private static final CatalogPropertiesConverter PROPERTIES_CONVERTER =
      new CatalogPropertiesConverter() {
        @Override
        public String transformPropertyToGravitinoCatalog(String configKey) {
          return configKey;
        }

        @Override
        public String transformPropertyToFlinkCatalog(String configKey) {
          return configKey;
        }

        @Override
        public String getFlinkCatalogType() {
          return IDENTIFIER;
        }
      };

  @Override
  public Catalog createCatalog(Context context) {
    CatalogManagerBinding managerBinding = CatalogManagerBinding.fromCatalogContext(context);
    FactoryUtils.createCatalogFactoryHelper(this, context);
    GenericInMemoryCatalog nativeCatalog = new GenericInMemoryCatalog(context.getName(), "default");
    BaseCatalog catalog =
        new BaseCatalog(context.getName(), context.getOptions(), "default", null, null) {
          @Override
          protected AbstractCatalog realCatalog() {
            return nativeCatalog;
          }

          @Override
          protected CatalogCompat catalogCompat() {
            return null;
          }
        };
    return BaseCatalog.withManagerBinding(catalog, managerBinding);
  }

  @Override
  public String factoryIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return Collections.emptySet();
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return Collections.emptySet();
  }

  @Override
  public String gravitinoCatalogProvider() {
    return PROVIDER;
  }

  @Override
  public org.apache.gravitino.Catalog.Type gravitinoCatalogType() {
    return org.apache.gravitino.Catalog.Type.RELATIONAL;
  }

  @Override
  public CatalogPropertiesConverter catalogPropertiesConverter() {
    return PROPERTIES_CONVERTER;
  }

  @Override
  public PartitionConverter partitionConverter() {
    return DefaultPartitionConverter.INSTANCE;
  }
}
