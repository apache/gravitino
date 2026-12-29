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
package org.apache.gravitino.trino.connector.system.table;

import static io.trino.spi.type.VarcharType.VARCHAR;

import com.google.common.base.Preconditions;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.SchemaTableName;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorManager;

/** This class managed all the system tables */
public class GravitinoSystemTableFactory {

  private final CatalogConnectorManager catalogConnectorManager;
  @Nullable private final String metalake;

  // Per instance, not static: the tables are bound to one CatalogConnectorManager, and only the
  // manager on the coordinator runs the load loop that fills in the registration state. A shared
  // registry would let any other connector in the JVM take it over.
  private final Map<SchemaTableName, GravitinoSystemTable> systemTables = new HashMap<>();

  /**
   * Constructs a new GravitinoSystemTableFactory.
   *
   * @param catalogConnectorManager the manager for catalog connectors
   * @param metalake the metalake this connector is configured with; the tables only report on it,
   *     so that two entry catalogs pointed at different metalakes do not report each other's state.
   *     Null when no metalake is configured, the tables then report on every metalake
   */
  public GravitinoSystemTableFactory(
      CatalogConnectorManager catalogConnectorManager, @Nullable String metalake) {
    this.catalogConnectorManager = catalogConnectorManager;
    this.metalake = metalake;

    registerSystemTables();
  }

  /** Register all the system tables */
  private void registerSystemTables() {
    systemTables.put(
        GravitinoSystemTableCatalog.TABLE_NAME,
        new GravitinoSystemTableCatalog(catalogConnectorManager, metalake));
    systemTables.put(
        GravitinoSystemTableCatalogStatus.TABLE_NAME,
        new GravitinoSystemTableCatalogStatus(catalogConnectorManager, metalake));
    systemTables.put(
        GravitinoSystemTableLoadStatus.TABLE_NAME,
        new GravitinoSystemTableLoadStatus(catalogConnectorManager, metalake));
  }

  /**
   * Loads the page data for a given system table.
   *
   * @param tableName the schema-qualified name of the table
   * @return the page containing the table's data
   * @throws IllegalArgumentException if the table does not exist
   */
  public Page loadPageData(SchemaTableName tableName) {
    Preconditions.checkArgument(systemTables.containsKey(tableName), "table does not exist");
    return systemTables.get(tableName).loadPageData();
  }

  /**
   * Loads system-table data filtered using the current user's credentials.
   *
   * @param tableName the schema-qualified table name
   * @param session the current query session
   * @return rows visible to the caller
   */
  public Page loadPageData(SchemaTableName tableName, ConnectorSession session) {
    Page page = loadPageData(tableName);
    if (!catalogConnectorManager.isUserForwardingEnabled()) {
      return page;
    }
    if (tableName.equals(GravitinoSystemTableLoadStatus.TABLE_NAME)) {
      // Global error text can contain catalog names and SQL from the service-identity load loop.
      BlockBuilder error = VARCHAR.createBlockBuilder(null, 1);
      if (page.getBlock(4).isNull(0)) {
        error.appendNull();
      } else {
        VARCHAR.writeString(error, "Catalog synchronization failed; see the coordinator log");
      }
      BlockBuilder metalakeErrors = VARCHAR.createBlockBuilder(null, 1);
      metalakeErrors.appendNull();
      return new Page(
          page.getBlock(0),
          page.getBlock(1),
          page.getBlock(2),
          page.getBlock(3),
          error.build(),
          metalakeErrors.build());
    }
    boolean catalogTable = tableName.equals(GravitinoSystemTableCatalog.TABLE_NAME);
    int metalakeColumn = catalogTable ? 3 : 0;
    int nameColumn = catalogTable ? 0 : 1;
    Set<String> metalakes = new HashSet<>();
    for (int i = 0; i < page.getPositionCount(); i++) {
      metalakes.add(VARCHAR.getSlice(page.getBlock(metalakeColumn), i).toStringUtf8());
    }
    if (metalakes.isEmpty()) {
      return page;
    }
    Map<String, Set<String>> visible =
        catalogConnectorManager.listCatalogsForUser(session.getIdentity(), metalakes);
    int[] positions = new int[page.getPositionCount()];
    int count = 0;
    for (int i = 0; i < page.getPositionCount(); i++) {
      String metalakeName = VARCHAR.getSlice(page.getBlock(metalakeColumn), i).toStringUtf8();
      String catalogName = VARCHAR.getSlice(page.getBlock(nameColumn), i).toStringUtf8();
      if (visible.getOrDefault(metalakeName, Set.of()).contains(catalogName)) {
        positions[count++] = i;
      }
    }
    return page.getPositions(positions, 0, count);
  }

  /**
   * Gets the table metadata for a given system table.
   *
   * @param tableName the schema-qualified name of the table
   * @return the table metadata
   * @throws IllegalArgumentException if the table does not exist
   */
  public ConnectorTableMetadata getTableMetaData(SchemaTableName tableName) {
    Preconditions.checkArgument(systemTables.containsKey(tableName), "table does not exist");
    return systemTables.get(tableName).getTableMetaData();
  }

  /**
   * Lists the names of every registered system table.
   *
   * @return the schema-qualified table names
   */
  public List<SchemaTableName> listTableNames() {
    return List.copyOf(systemTables.keySet());
  }

  /**
   * Checks whether a system table is registered.
   *
   * @param tableName the schema-qualified name of the table
   * @return true if the table exists, false otherwise
   */
  public boolean tableExists(SchemaTableName tableName) {
    return systemTables.containsKey(tableName);
  }
}
