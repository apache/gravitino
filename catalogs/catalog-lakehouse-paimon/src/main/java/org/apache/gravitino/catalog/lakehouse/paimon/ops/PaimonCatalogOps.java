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
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConfig;
import org.apache.gravitino.rel.TableChange;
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
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;

/** Table operation proxy that handles table operations of an underlying Apache Paimon catalog. */
public class PaimonCatalogOps implements AutoCloseable {

  private final PaimonBackendCatalogWrapper paimonBackendCatalogWrapper;
  private final String backend;
  protected Catalog catalog;

  public PaimonCatalogOps(PaimonConfig paimonConfig) {
    backend = paimonConfig.get(PaimonConfig.CATALOG_BACKEND);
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
    return catalog.getDatabase(databaseName).options();
  }

  public void createDatabase(String databaseName, Map<String, String> properties)
      throws DatabaseAlreadyExistException {
    catalog.createDatabase(databaseName, false, properties);
  }

  public void dropDatabase(String databaseName, boolean cascade)
      throws DatabaseNotExistException, DatabaseNotEmptyException {
    catalog.dropDatabase(databaseName, false, cascade);
  }

  public List<String> listTables(String databaseName) throws DatabaseNotExistException {
    return catalog.listTables(databaseName);
  }

  public Table loadTable(String tableName) throws TableNotExistException {
    return catalog.getTable(tableIdentifier(tableName));
  }

  public void createTable(String tableName, Schema schema)
      throws Catalog.TableAlreadyExistException, DatabaseNotExistException {
    catalog.createTable(tableIdentifier(tableName), schema, false);
  }

  public void purgeTable(String tableName) throws TableNotExistException {
    catalog.dropTable(tableIdentifier(tableName), false);
  }

  public void alterTable(String tableName, TableChange... changes)
      throws ColumnAlreadyExistException, TableNotExistException, ColumnNotExistException {
    catalog.alterTable(tableIdentifier(tableName), buildSchemaChanges(changes), false);
  }

  public void renameTable(String fromTableName, String toTableName)
      throws TableNotExistException, TableAlreadyExistException {
    catalog.renameTable(tableIdentifier(fromTableName), tableIdentifier(toTableName), false);
  }

  public List<String> listViews(String databaseName) throws DatabaseNotExistException {
    try {
      return catalog.listViews(databaseName);
    } catch (UnsupportedOperationException e) {
      throw unsupportedViewOperation("listing views in database", databaseName, e);
    }
  }

  public View loadView(String viewName) throws ViewNotExistException {
    try {
      return catalog.getView(viewIdentifier(viewName));
    } catch (UnsupportedOperationException e) {
      throw unsupportedViewOperation("loading view", viewName, e);
    }
  }

  public void createView(String viewName, View view)
      throws ViewAlreadyExistException, DatabaseNotExistException {
    try {
      catalog.createView(viewIdentifier(viewName), view, false);
    } catch (UnsupportedOperationException e) {
      throw unsupportedViewOperation("creating view", viewName, e);
    }
  }

  public void alterView(String viewName, List<ViewChange> changes) throws ViewNotExistException {
    try {
      catalog.alterView(viewIdentifier(viewName), changes, false);
    } catch (DialectAlreadyExistException | DialectNotExistException e) {
      throw new IllegalArgumentException(
          String.format("Cannot alter view %s: %s", viewName, e.getMessage()), e);
    } catch (UnsupportedOperationException e) {
      throw unsupportedViewOperation("altering view", viewName, e);
    }
  }

  public void renameView(String fromViewName, String toViewName)
      throws ViewNotExistException, ViewAlreadyExistException {
    try {
      catalog.renameView(viewIdentifier(fromViewName), viewIdentifier(toViewName), false);
    } catch (UnsupportedOperationException e) {
      throw unsupportedViewOperation("renaming view", fromViewName, e);
    }
  }

  public void dropView(String viewName) throws ViewNotExistException {
    try {
      catalog.dropView(viewIdentifier(viewName), false);
    } catch (UnsupportedOperationException e) {
      throw unsupportedViewOperation("dropping view", viewName, e);
    }
  }

  private UnsupportedOperationException unsupportedViewOperation(
      String action, String target, UnsupportedOperationException e) {
    if (StringUtils.isNotBlank(e.getMessage())) {
      return e;
    }
    return new UnsupportedOperationException(
        String.format("Paimon backend '%s' does not support %s %s", backend, action, target), e);
  }

  private Identifier tableIdentifier(String tableName) {
    return Identifier.fromString(tableName);
  }

  private Identifier viewIdentifier(String viewName) {
    return Identifier.fromString(viewName);
  }
}
