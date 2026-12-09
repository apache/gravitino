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
package org.apache.gravitino.catalog.lakehouse.delta;

import java.util.Map;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.BasePropertiesMetadata;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;
import org.apache.gravitino.rel.Table;

/** Relational catalog for creating and registering Delta Lake tables. */
public class DeltaLakeCatalog extends BaseCatalog<DeltaLakeCatalog> {
  static final String DELTA_ID = "gravitino.delta.table-id";
  static final String WAREHOUSE = "warehouse";
  private static final PropertiesMetadata CATALOG_PROPERTIES =
      new BaseCatalogPropertiesMetadata() {
        @Override
        protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
          return Map.of(
              WAREHOUSE,
              PropertyEntry.stringOptionalPropertyEntry(
                  WAREHOUSE, "Root URI for managed Delta tables", true, null, false));
        }
      };
  private static final PropertiesMetadata SCHEMA_PROPERTIES =
      new BasePropertiesMetadata() {
        @Override
        protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
          return Map.of();
        }
      };
  private static final PropertiesMetadata TABLE_PROPERTIES =
      new BasePropertiesMetadata() {
        @Override
        protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
          return Map.of(
              Table.PROPERTY_LOCATION,
              PropertyEntry.stringOptionalPropertyEntry(
                  Table.PROPERTY_LOCATION,
                  "Location for an external registration",
                  true,
                  null,
                  false),
              Table.PROPERTY_EXTERNAL,
              PropertyEntry.booleanPropertyEntry(
                  Table.PROPERTY_EXTERNAL,
                  "Register an existing table (true) or create a managed table (false)",
                  true,
                  true,
                  null,
                  false,
                  false),
              Table.PROPERTY_TABLE_FORMAT,
              PropertyEntry.stringOptionalPropertyEntry(
                  Table.PROPERTY_TABLE_FORMAT, "Delta table format", true, "delta", false),
              DELTA_ID,
              PropertyEntry.stringReservedPropertyEntry(
                  DELTA_ID, "Identifier of the registered Delta log", true));
        }
      };

  @Override
  public String shortName() {
    return "lakehouse-delta";
  }

  @Override
  protected CatalogOperations newOps(Map<String, String> config) {
    return new DeltaLakeCatalogOperations();
  }

  @Override
  protected Capability newCapability() {
    return new Capability() {
      @Override
      public CapabilityResult managedStorage(Scope scope) {
        if (scope == Scope.SCHEMA || scope == Scope.TABLE) {
          return CapabilityResult.SUPPORTED;
        }
        return Capability.super.managedStorage(scope);
      }
    };
  }

  @Override
  public PropertiesMetadata catalogPropertiesMetadata() {
    return CATALOG_PROPERTIES;
  }

  @Override
  public PropertiesMetadata schemaPropertiesMetadata() {
    return SCHEMA_PROPERTIES;
  }

  @Override
  public PropertiesMetadata tablePropertiesMetadata() {
    return TABLE_PROPERTIES;
  }

  @Override
  public boolean supportsPathBasedCredentials() {
    return false;
  }
}
