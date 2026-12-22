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
package org.apache.gravitino.catalog.lakehouse.paimon.ops;

import static org.apache.gravitino.catalog.lakehouse.paimon.utils.CatalogUtils.loadCatalogBackend;
import static org.apache.gravitino.catalog.lakehouse.paimon.utils.TableOpsUtils.buildSchemaChanges;

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConfig;
import org.apache.gravitino.exceptions.ServiceUnavailableException;
import org.apache.gravitino.rel.TableChange;
import org.apache.paimon.catalog.AbstractCatalog;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Catalog.ColumnAlreadyExistException;
import org.apache.paimon.catalog.Catalog.ColumnNotExistException;
import org.apache.paimon.catalog.Catalog.DatabaseAlreadyExistException;
import org.apache.paimon.catalog.Catalog.DatabaseNotEmptyException;
import org.apache.paimon.catalog.Catalog.DatabaseNotExistException;
import org.apache.paimon.catalog.Catalog.DialectAlreadyExistException;
import org.apache.paimon.catalog.Catalog.DialectNotExistException;
import org.apache.paimon.catalog.Catalog.TableAlreadyExistException;
import org.apache.paimon.catalog.Catalog.TableNotExistException;
import org.apache.paimon.catalog.Catalog.ViewAlreadyExistException;
import org.apache.paimon.catalog.Catalog.ViewNotExistException;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;

/** Table operation proxy that handles table operations of an underlying Apache Paimon catalog. */
public class PaimonCatalogOps implements AutoCloseable {

  // The connector runs Paimon 1.2 in a separate plugin from the 2.1 REST service.
  // Only the service can tell a live fast-forward from a crash and safely restore the backup.
  private static final String FORWARD_MARKER = ".rest-forward/target";

  private final PaimonBackendCatalogWrapper paimonBackendCatalogWrapper;
  protected Catalog catalog;

  public PaimonCatalogOps(PaimonConfig paimonConfig) {
    paimonBackendCatalogWrapper = loadCatalogBackend(paimonConfig);
    Preconditions.checkArgument(
        paimonBackendCatalogWrapper.getCatalog() != null,
        "Cannot load Paimon backend catalog instance");
    catalog = paimonBackendCatalogWrapper.getCatalog();
  }

  @Override
  public void close() throws Exception {
    if (paimonBackendCatalogWrapper != null) {
      paimonBackendCatalogWrapper.close();
    }
  }

  public List<String> listDatabases() {
    return catalog.listDatabases();
  }

  public Map<String, String> loadDatabase(String databaseName) throws DatabaseNotExistException {
    // REST DDL uses a separate instance. Paimon has no database cache invalidation API.
    Catalog backend =
        catalog instanceof CachingCatalog ? ((CachingCatalog) catalog).wrapped() : catalog;
    return backend.getDatabase(databaseName).options();
  }

  public void createDatabase(String databaseName, Map<String, String> properties)
      throws DatabaseAlreadyExistException {
    catalog.createDatabase(databaseName, false, properties);
  }

  public void dropDatabase(String databaseName, boolean cascade)
      throws DatabaseNotExistException, DatabaseNotEmptyException {
    Catalog backend = backend();
    if (backend instanceof FileSystemCatalog && !CatalogUtils.isSystemDatabase(databaseName)) {
      List<String> visible = catalog.listTables(databaseName);
      if ((!cascade && !visible.isEmpty())
          || !pendingTables((FileSystemCatalog) backend, databaseName, Collections.emptySet())
              .isEmpty()) {
        throw new DatabaseNotEmptyException(databaseName);
      }
    }
    catalog.dropDatabase(databaseName, false, cascade);
  }

  public List<String> listTables(String databaseName) throws DatabaseNotExistException {
    List<String> tables = catalog.listTables(databaseName);
    Catalog backend = backend();
    if (!(backend instanceof FileSystemCatalog) || CatalogUtils.isSystemDatabase(databaseName)) {
      return tables;
    }
    // A filesystem catalog temporarily omits a table without a visible schema. Include the
    // reserved name so a non-cascading drop can never mistake this database for an empty one.
    Set<String> visible = new HashSet<>(tables);
    visible.addAll(pendingTables((FileSystemCatalog) backend, databaseName, visible));
    if (visible.size() == tables.size()) {
      return tables;
    }
    List<String> result = new ArrayList<>(visible);
    Collections.sort(result);
    return result;
  }

  public Table loadTable(String tableName) throws TableNotExistException {
    // REST mutations use another catalog instance. Refresh the connector cache before importing.
    Identifier table = availableTable(tableName);
    catalog.invalidateTable(table);
    return catalog.getTable(table);
  }

  public void createTable(String tableName, Schema schema)
      throws Catalog.TableAlreadyExistException, DatabaseNotExistException {
    catalog.createTable(availableDestination(tableName), schema, false);
  }

  public void purgeTable(String tableName) throws TableNotExistException {
    catalog.dropTable(availableTable(tableName), false);
  }

  public void alterTable(String tableName, TableChange... changes)
      throws ColumnAlreadyExistException, TableNotExistException, ColumnNotExistException {
    catalog.alterTable(availableTable(tableName), buildSchemaChanges(changes), false);
  }

  public void renameTable(String fromTableName, String toTableName)
      throws TableNotExistException, TableAlreadyExistException {
    catalog.renameTable(availableTable(fromTableName), availableDestination(toTableName), false);
  }

  public List<String> listViews(String databaseName) throws DatabaseNotExistException {
    return catalog.listViews(databaseName);
  }

  public View loadView(String viewName) throws ViewNotExistException {
    return catalog.getView(viewIdentifier(viewName));
  }

  public void createView(String viewName, View view)
      throws ViewAlreadyExistException, DatabaseNotExistException {
    catalog.createView(viewIdentifier(viewName), view, false);
  }

  public void alterView(String viewName, List<ViewChange> changes) throws ViewNotExistException {
    try {
      catalog.alterView(viewIdentifier(viewName), changes, false);
    } catch (DialectAlreadyExistException | DialectNotExistException e) {
      throw new IllegalArgumentException(
          String.format("Cannot alter view %s: %s", viewName, e.getMessage()), e);
    }
  }

  public void renameView(String fromViewName, String toViewName)
      throws ViewNotExistException, ViewAlreadyExistException {
    catalog.renameView(viewIdentifier(fromViewName), viewIdentifier(toViewName), false);
  }

  public void dropView(String viewName) throws ViewNotExistException {
    catalog.dropView(viewIdentifier(viewName), false);
  }

  private Catalog backend() {
    Catalog backend = catalog;
    while (backend instanceof DelegateCatalog) {
      backend = ((DelegateCatalog) backend).wrapped();
    }
    return backend;
  }

  private Identifier availableTable(String name) {
    Identifier table = Identifier.fromString(name);
    if (pending(table)) {
      throw new ServiceUnavailableException(
          "Table %s has a pending Paimon fast-forward. Retry after recovery by the REST service.",
          name);
    }
    return table;
  }

  private Identifier availableDestination(String name) throws TableAlreadyExistException {
    Identifier table = Identifier.fromString(name);
    if (pending(table)) {
      throw new TableAlreadyExistException(table);
    }
    return table;
  }

  private boolean pending(Identifier table) {
    Catalog backend = backend();
    if (!(backend instanceof AbstractCatalog) || CatalogUtils.isTableInSystemDatabase(table)) {
      return false;
    }
    AbstractCatalog nativeCatalog = (AbstractCatalog) backend;
    try {
      return nativeCatalog
          .fileIO()
          .exists(new Path(nativeCatalog.getTableLocation(table), FORWARD_MARKER));
    } catch (IOException e) {
      throw new ServiceUnavailableException(
          e, "Cannot check fast-forward status of table %s.", table);
    }
  }

  private static List<String> pendingTables(
      FileSystemCatalog fs, String database, Set<String> visible) {
    List<String> pending = new ArrayList<>();
    try {
      for (FileStatus entry : fs.fileIO().listDirectories(fs.newDatabasePath(database))) {
        Path path = entry.getPath();
        if (!visible.contains(path.getName())
            && fs.fileIO().exists(new Path(path, FORWARD_MARKER))) {
          pending.add(path.getName());
        }
      }
      return pending;
    } catch (IOException e) {
      throw new ServiceUnavailableException(
          e, "Cannot check pending fast-forwards in %s.", database);
    }
  }

  private Identifier viewIdentifier(String viewName) {
    return Identifier.fromString(viewName);
  }
}
