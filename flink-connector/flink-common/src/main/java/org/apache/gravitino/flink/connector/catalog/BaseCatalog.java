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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogDatabase;
import org.apache.flink.table.catalog.CatalogDatabaseImpl;
import org.apache.flink.table.catalog.CatalogFunction;
import org.apache.flink.table.catalog.CatalogPartition;
import org.apache.flink.table.catalog.CatalogPartitionSpec;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.CatalogView;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogBaseTable;
import org.apache.flink.table.catalog.ResolvedCatalogView;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.catalog.WatermarkSpec;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotEmptyException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.FunctionAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.FunctionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionAlreadyExistsException;
import org.apache.flink.table.catalog.exceptions.PartitionNotExistException;
import org.apache.flink.table.catalog.exceptions.PartitionSpecInvalidException;
import org.apache.flink.table.catalog.exceptions.TableAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.catalog.exceptions.TableNotPartitionedException;
import org.apache.flink.table.catalog.exceptions.TablePartitionedException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.expressions.Expression;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.exceptions.ViewAlreadyExistsException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.flink.connector.utils.PropertyUtils;
import org.apache.gravitino.flink.connector.utils.TableUtils;
import org.apache.gravitino.flink.connector.utils.TypeUtils;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Dialects;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.ViewChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The BaseCatalog that provides a default implementation for all methods in the {@link
 * org.apache.flink.table.catalog.Catalog} interface.
 */
public abstract class BaseCatalog extends AbstractCatalog {
  private static final Logger LOG = LoggerFactory.getLogger(BaseCatalog.class);
  private static final String FLINK_SCHEMA_NUM_COLUMNS_KEY = "flink.schema.num-columns";

  private final SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter;
  private final PartitionConverter partitionConverter;
  private final Map<String, String> catalogOptions;

  @Nullable private volatile CatalogManagerBinding storeBinding;
  @Nullable private volatile CatalogManagerHold managerHold;
  @Nullable private CatalogManagerHold openingHold;
  @Nullable private GravitinoCatalogManager.ConfigurationBinding managerBinding;
  private boolean opening;
  private boolean opened;
  private volatile boolean closed;
  private volatile LoadedCatalog loadedCatalog;

  protected BaseCatalog(
      String catalogName,
      Map<String, String> catalogOptions,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    super(catalogName, defaultDatabase);
    this.schemaAndTablePropertiesConverter = schemaAndTablePropertiesConverter;
    this.partitionConverter = partitionConverter;
    this.catalogOptions = catalogOptions;
  }

  /**
   * Makes a catalog created by a factory use the catalog manager of the Gravitino catalog store of
   * the creating session, instead of the only registered manager.
   *
   * @param catalog the catalog that the factory created
   * @param managerBinding the binding of the session's Gravitino catalog store, or null if the
   *     session does not use one
   * @param <T> the type of the catalog
   * @return the catalog
   */
  public static <T> T withManagerBinding(
      T catalog, @Nullable CatalogManagerBinding managerBinding) {
    if (catalog instanceof BaseCatalog) {
      ((BaseCatalog) catalog).storeBinding = managerBinding;
    }
    return catalog;
  }

  protected abstract AbstractCatalog realCatalog();

  /**
   * Converts a Flink logical type to a Gravitino type. Subclasses may override this to special-case
   * types whose default mapping does not fit a particular catalog (e.g. Oracle has no pure date
   * type, so its catalog maps Flink's {@code DATE} to a Gravitino timestamp instead).
   *
   * @param logicalType the Flink logical type
   * @return the corresponding Gravitino type
   */
  protected Type toGravitinoType(LogicalType logicalType) {
    return TypeUtils.toGravitinoType(logicalType);
  }

  /**
   * Converts a Gravitino type to a Flink type, allowing catalog-specific native type mappings.
   *
   * @param type the Gravitino type
   * @return the corresponding Flink data type
   */
  protected DataType toFlinkType(Type type) {
    return TypeUtils.toFlinkType(type);
  }

  @Override
  public synchronized void open() throws CatalogException {
    boolean newHold = managerHold == null;
    opening = true;
    try {
      if (newHold) {
        openingHold = bindManager(false);
      }
      openCatalog();
      // Without an opening hold, a reopen can bind a hold while the native catalog opens.
      if (newHold && openingHold != null) {
        managerHold = openingHold;
        openingHold = null;
      }
      opened = true;
      closed = false;
    } catch (RuntimeException | Error failure) {
      loadedCatalog = null;
      closed = !opened;
      if (newHold) {
        CatalogManagerHold hold = openingHold;
        openingHold = null;
        if (hold != null) {
          try {
            hold.close();
          } catch (RuntimeException | Error cleanupFailure) {
            if (cleanupFailure != failure) {
              failure.addSuppressed(cleanupFailure);
            }
          }
        }
      }
      throw failure;
    } finally {
      opening = false;
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public synchronized void close() throws CatalogException {
    try {
      closeCatalog();
    } catch (RuntimeException | Error failure) {
      markClosed();
      try {
        releaseManagerHold();
      } catch (RuntimeException | Error cleanupFailure) {
        if (cleanupFailure != failure) {
          failure.addSuppressed(cleanupFailure);
        }
      }
      throw failure;
    }
    markClosed();
    releaseManagerHold();
  }

  /** Opens the native catalog while this catalog holds its Gravitino manager, if registered. */
  protected void openCatalog() throws CatalogException {
    realCatalog().open();
  }

  /** Closes the native catalog before releasing the Gravitino manager hold. */
  protected void closeCatalog() throws CatalogException {
    realCatalog().close();
  }

  @Override
  public List<String> listDatabases() throws CatalogException {
    try {
      return Arrays.asList(catalog().asSchemas().listSchemas());
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public CatalogDatabase getDatabase(String databaseName)
      throws DatabaseNotExistException, CatalogException {
    try {
      Schema schema = catalog().asSchemas().loadSchema(databaseName);
      Map<String, String> schemaProperties =
          PropertyUtils.propertiesWithSecrets(schema.properties(), schema::supportsSecrets);
      Map<String, String> properties =
          schemaAndTablePropertiesConverter.toFlinkDatabaseProperties(schemaProperties);
      return new CatalogDatabaseImpl(properties, schema.comment());
    } catch (NoSuchSchemaException e) {
      throw new DatabaseNotExistException(catalogName(), databaseName);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public boolean databaseExists(String databaseName) throws CatalogException {
    try {
      return catalog().asSchemas().schemaExists(databaseName);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public void createDatabase(
      String databaseName, CatalogDatabase catalogDatabase, boolean ignoreIfExists)
      throws DatabaseAlreadyExistException, CatalogException {
    try {
      Map<String, String> properties =
          schemaAndTablePropertiesConverter.toGravitinoSchemaProperties(
              catalogDatabase.getProperties());
      catalog().asSchemas().createSchema(databaseName, catalogDatabase.getComment(), properties);
    } catch (SchemaAlreadyExistsException e) {
      if (!ignoreIfExists) {
        throw new DatabaseAlreadyExistException(catalogName(), databaseName);
      }
    } catch (NoSuchCatalogException e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public void dropDatabase(String databaseName, boolean ignoreIfNotExists, boolean cascade)
      throws DatabaseNotExistException, DatabaseNotEmptyException, CatalogException {
    try {
      boolean dropped = catalog().asSchemas().dropSchema(databaseName, cascade);
      if (!dropped && !ignoreIfNotExists) {
        throw new DatabaseNotExistException(catalogName(), databaseName);
      }
    } catch (NonEmptySchemaException e) {
      throw new DatabaseNotEmptyException(catalogName(), databaseName);
    } catch (NoSuchCatalogException e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public void alterDatabase(
      String databaseName, CatalogDatabase catalogDatabase, boolean ignoreIfNotExists)
      throws DatabaseNotExistException, CatalogException {
    try {
      SchemaChange[] schemaChanges = getSchemaChange(getDatabase(databaseName), catalogDatabase);
      catalog().asSchemas().alterSchema(databaseName, schemaChanges);
    } catch (NoSuchSchemaException e) {
      if (!ignoreIfNotExists) {
        throw new DatabaseNotExistException(catalogName(), databaseName);
      }
    } catch (NoSuchCatalogException e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public List<String> listTables(String databaseName)
      throws DatabaseNotExistException, CatalogException {
    try {
      return Stream.of(catalog().asTableCatalog().listTables(Namespace.of(databaseName)))
          .map(NameIdentifier::name)
          .collect(Collectors.toList());
    } catch (NoSuchSchemaException e) {
      throw new DatabaseNotExistException(catalogName(), databaseName, e);
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public List<String> listViews(String databaseName)
      throws DatabaseNotExistException, CatalogException {
    try {
      ViewCatalog viewCatalog = catalog().asViewCatalog();
      // TODO: Currently returns all VIRTUAL_VIEW entries from the underlying catalog regardless of
      // dialect. Views created by other engines (e.g. Trino, Spark) may appear here but will fail
      // when Flink attempts to load them. Consider filtering to only dialects that Flink can handle
      // (hive, flink), but this requires per-view property inspection which is expensive.
      return Arrays.stream(viewCatalog.listViews(Namespace.of(databaseName)))
          .map(NameIdentifier::name)
          .collect(Collectors.toList());
    } catch (UnsupportedOperationException e) {
      // Flink's listViews contract allows returning an empty list when views are not supported.
      LOG.debug("Catalog {} does not support views; returning empty view list", catalogName(), e);
      return Collections.emptyList();
    } catch (NoSuchSchemaException e) {
      throw new DatabaseNotExistException(catalogName(), databaseName, e);
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public CatalogBaseTable getTable(ObjectPath tablePath)
      throws TableNotExistException, CatalogException {
    NameIdentifier ident =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    try {
      Table table = catalog().asTableCatalog().loadTable(ident);
      return toFlinkTable(table, tablePath);
    } catch (NoSuchTableException | NoSuchSchemaException e) {
      // Fall through to check views. A missing schema means the table does not exist.
    } catch (ForbiddenException e) {
      throw new CatalogException(e);
    } catch (CatalogException e) {
      throw e;
    } catch (Exception e) {
      LOG.warn("Failed to load table {} from catalog {}", ident, catalogName(), e);
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }

    return loadViewOrThrow(tablePath);
  }

  @Override
  public boolean tableExists(ObjectPath tablePath) throws CatalogException {
    NameIdentifier ident =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    try {
      if (catalog().asTableCatalog().tableExists(ident)) {
        return true;
      }
    } catch (ForbiddenException e) {
      throw new CatalogException(e);
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
    try {
      return catalog().asViewCatalog().viewExists(ident);
    } catch (UnsupportedOperationException e) {
      LOG.debug(
          "Catalog {} does not support views; viewExists returns false for {}",
          catalogName(),
          ident,
          e);
      return false;
    } catch (NoSuchSchemaException e) {
      LOG.debug(
          "Schema not found when checking viewExists for {} in catalog {}; returning false",
          ident,
          catalogName(),
          e);
      return false;
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public void dropTable(ObjectPath tablePath, boolean ignoreIfNotExists)
      throws TableNotExistException, CatalogException {
    NameIdentifier ident =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());

    try {
      boolean tableDropped = dropTableEntry(ident);
      boolean viewDropped = false;
      try {
        viewDropped = catalog().asViewCatalog().dropView(ident);
      } catch (UnsupportedOperationException e) {
        LOG.debug(
            "Catalog {} does not support views; skipping dropView for {}", catalogName(), ident, e);
      }
      if (!tableDropped && !viewDropped && !ignoreIfNotExists) {
        throw new TableNotExistException(catalogName(), tablePath);
      }
      if (tableDropped) {
        invalidateTable(tablePath);
      }
    } catch (TableNotExistException e) {
      throw e;
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  /**
   * Drops the table entry. Subclasses may override to use a different drop strategy (e.g., purge).
   *
   * @param ident the Gravitino name identifier of the table to drop
   * @return {@code true} if the table existed and was dropped.
   */
  protected boolean dropTableEntry(NameIdentifier ident) {
    return catalog().asTableCatalog().dropTable(ident);
  }

  @Override
  public void renameTable(ObjectPath tablePath, String newTableName, boolean ignoreIfNotExists)
      throws TableNotExistException, TableAlreadyExistException, CatalogException {
    NameIdentifier srcIdent =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    ObjectPath newPath = new ObjectPath(tablePath.getDatabaseName(), newTableName);

    try {
      catalog().asTableCatalog().alterTable(srcIdent, TableChange.rename(newTableName));
      // Invalidate native catalog cache after successful rename
      invalidateTable(tablePath);
      return;
    } catch (NoSuchTableException ignored) {
      // source is not a table, try as a view below
    } catch (TableAlreadyExistsException e) {
      throw new TableAlreadyExistException(catalogName(), newPath, e);
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }

    ViewCatalog viewCatalog;
    try {
      viewCatalog = catalog().asViewCatalog();
    } catch (UnsupportedOperationException e) {
      // catalog does not support views; source does not exist as table or view
      if (!ignoreIfNotExists) {
        throw new TableNotExistException(catalogName(), tablePath);
      }
      return;
    }

    try {
      viewCatalog.alterView(srcIdent, ViewChange.rename(newTableName));
    } catch (NoSuchViewException e) {
      if (!ignoreIfNotExists) {
        throw new TableNotExistException(catalogName(), tablePath, e);
      }
    } catch (ViewAlreadyExistsException e) {
      throw new TableAlreadyExistException(catalogName(), newPath, e);
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @Override
  public void createTable(ObjectPath tablePath, CatalogBaseTable table, boolean ignoreIfExists)
      throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
    Preconditions.checkArgument(
        table instanceof ResolvedCatalogBaseTable, "table should be resolved");

    if (table.getTableKind() == CatalogBaseTable.TableKind.VIEW) {
      createView(tablePath, (ResolvedCatalogView) table, ignoreIfExists);
      return;
    }

    NameIdentifier identifier =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());

    ResolvedCatalogBaseTable<?> resolvedTable = (ResolvedCatalogBaseTable<?>) table;
    rejectUnsupportedSchemaElements(resolvedTable);
    Column[] columns =
        resolvedTable.getResolvedSchema().getColumns().stream()
            .map(this::toGravitinoColumn)
            .toArray(Column[]::new);
    String comment = table.getComment();
    Map<String, String> flinkOptions = table.getOptions();
    Map<String, String> properties =
        schemaAndTablePropertiesConverter.toGravitinoTableProperties(flinkOptions);
    Transform[] partitions =
        partitionConverter.toGravitinoPartitions(((CatalogTable) table).getPartitionKeys());
    Index[] indices = getGrivatinoIndices(resolvedTable);

    try {
      catalog()
          .asTableCatalog()
          .createTable(
              identifier,
              columns,
              comment,
              properties,
              partitions,
              toGravitinoDistribution(flinkOptions),
              new SortOrder[0],
              indices);
    } catch (NoSuchSchemaException e) {
      throw new DatabaseNotExistException(catalogName(), tablePath.getDatabaseName(), e);
    } catch (TableAlreadyExistsException e) {
      if (!ignoreIfExists) {
        throw new TableAlreadyExistException(catalogName(), tablePath, e);
      }
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  private void createView(ObjectPath tablePath, ResolvedCatalogView view, boolean ignoreIfExists)
      throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
    NameIdentifier identifier =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    Column[] columns = toGravitinoColumns(view);
    Representation[] representations = buildViewRepresentations(view);
    Map<String, String> options = new HashMap<>(view.getOptions());
    options.put(FLINK_SCHEMA_NUM_COLUMNS_KEY, String.valueOf(columns.length));
    try {
      catalog()
          .asViewCatalog()
          .createView(identifier, view.getComment(), columns, representations, null, null, options);
    } catch (NoSuchSchemaException e) {
      throw new DatabaseNotExistException(catalogName(), tablePath.getDatabaseName(), e);
    } catch (ViewAlreadyExistsException e) {
      if (!ignoreIfExists) {
        throw new TableAlreadyExistException(catalogName(), tablePath, e);
      }
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  private static Index[] getGrivatinoIndices(ResolvedCatalogBaseTable<?> resolvedTable) {
    Optional<UniqueConstraint> primaryKey = resolvedTable.getResolvedSchema().getPrimaryKey();
    List<String> primaryColumns = primaryKey.map(UniqueConstraint::getColumns).orElse(null);
    if (primaryColumns == null) {
      return new Index[0];
    }
    String[][] primaryField =
        primaryColumns.stream()
            .map(primaryColumn -> new String[] {primaryColumn})
            .toArray(String[][]::new);
    Index primary = Indexes.primary("primary", primaryField, Collections.emptyMap());
    return new Index[] {primary};
  }

  /**
   * The method only is used to change the comments. To alter columns, use the other alterTable API
   * and provide a list of TableChanges.
   *
   * @param tablePath path of the table or view to be modified
   * @param newTable the new table definition
   * @param ignoreIfNotExists flag to specify behavior when the table or view does not exist: if set
   *     to false, throw an exception, if set to true, do nothing.
   * @throws TableNotExistException if the table not exists.
   * @throws CatalogException in case of any runtime exception.
   */
  @Override
  public void alterTable(ObjectPath tablePath, CatalogBaseTable newTable, boolean ignoreIfNotExists)
      throws TableNotExistException, CatalogException {
    CatalogBaseTable existingTable;

    try {
      existingTable = this.getTable(tablePath);
    } catch (TableNotExistException e) {
      if (!ignoreIfNotExists) {
        throw e;
      }
      return;
    }

    if (existingTable.getTableKind() != newTable.getTableKind()) {
      throw new CatalogException(
          String.format(
              "Table types don't match. Existing table is '%s' and new table is '%s'.",
              existingTable.getTableKind(), newTable.getTableKind()));
    }

    NameIdentifier identifier =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());

    if (newTable.getTableKind() == CatalogBaseTable.TableKind.VIEW) {
      try {
        catalog()
            .asViewCatalog()
            .alterView(
                identifier,
                toReplaceViewChange(
                    existingTable,
                    (ResolvedCatalogView) newTable,
                    buildViewRepresentations((ResolvedCatalogView) newTable)));
      } catch (NoSuchViewException e) {
        if (!ignoreIfNotExists) {
          throw new TableNotExistException(catalogName(), tablePath, e);
        }
      } catch (Exception e) {
        LOG.warn("Failed to alter view {} in catalog {}", identifier, catalogName(), e);
        throw new CatalogException(e);
      } finally {
        CatalogManagerHold.keepAlive(this);
      }
    } else {
      TableChange[] changes = getGravitinoTableChanges(existingTable, newTable);
      if (alterGravitinoTable(identifier, changes)) {
        // Invalidate native catalog cache after successful alter
        invalidateTable(tablePath);
      }
    }
  }

  @Override
  public void alterTable(
      ObjectPath tablePath,
      CatalogBaseTable newTable,
      List<org.apache.flink.table.catalog.TableChange> tableChanges,
      boolean ignoreIfNotExists)
      throws TableNotExistException, CatalogException {
    CatalogBaseTable existingTable;
    try {
      existingTable = this.getTable(tablePath);
    } catch (TableNotExistException e) {
      if (!ignoreIfNotExists) {
        throw e;
      }
      return;
    }

    if (existingTable.getTableKind() != newTable.getTableKind()) {
      throw new CatalogException(
          String.format(
              "Table types don't match. Existing table is '%s' and new table is '%s'.",
              existingTable.getTableKind(), newTable.getTableKind()));
    }

    NameIdentifier identifier =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());

    if (newTable.getTableKind() == CatalogBaseTable.TableKind.VIEW) {
      try {
        catalog()
            .asViewCatalog()
            .alterView(
                identifier,
                toReplaceViewChange(
                    tableChanges,
                    (ResolvedCatalogView) newTable,
                    buildViewRepresentations((ResolvedCatalogView) newTable)));
      } catch (NoSuchViewException e) {
        if (!ignoreIfNotExists) {
          throw new TableNotExistException(catalogName(), tablePath, e);
        }
      } catch (Exception e) {
        LOG.warn("Failed to alter view {} in catalog {}", identifier, catalogName(), e);
        throw new CatalogException(e);
      } finally {
        CatalogManagerHold.keepAlive(this);
      }
    } else {
      TableChange[] changes = getGravitinoTableChanges(tableChanges);
      if (alterGravitinoTable(identifier, changes)) {
        // Invalidate native catalog cache after successful alter
        invalidateTable(tablePath);
      }
    }
  }

  @Override
  public List<CatalogPartitionSpec> listPartitions(ObjectPath tablePath)
      throws TableNotExistException, TableNotPartitionedException, CatalogException {
    return realCatalog().listPartitions(tablePath);
  }

  @Override
  public List<CatalogPartitionSpec> listPartitions(
      ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
      throws TableNotExistException,
          TableNotPartitionedException,
          PartitionSpecInvalidException,
          CatalogException {
    return realCatalog().listPartitions(tablePath, partitionSpec);
  }

  @Override
  public List<CatalogPartitionSpec> listPartitionsByFilter(
      ObjectPath tablePath, List<Expression> filter)
      throws TableNotExistException, TableNotPartitionedException, CatalogException {
    return realCatalog().listPartitionsByFilter(tablePath, filter);
  }

  @Override
  public CatalogPartition getPartition(ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
      throws PartitionNotExistException, CatalogException {
    return realCatalog().getPartition(tablePath, partitionSpec);
  }

  @Override
  public boolean partitionExists(ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
      throws CatalogException {
    return realCatalog().partitionExists(tablePath, partitionSpec);
  }

  @Override
  public void createPartition(
      ObjectPath objectPath,
      CatalogPartitionSpec catalogPartitionSpec,
      CatalogPartition catalogPartition,
      boolean b)
      throws TableNotExistException,
          TableNotPartitionedException,
          PartitionSpecInvalidException,
          PartitionAlreadyExistsException,
          CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void dropPartition(
      ObjectPath objectPath, CatalogPartitionSpec catalogPartitionSpec, boolean b)
      throws PartitionNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void alterPartition(
      ObjectPath objectPath,
      CatalogPartitionSpec catalogPartitionSpec,
      CatalogPartition catalogPartition,
      boolean b)
      throws PartitionNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public List<String> listFunctions(String s) throws DatabaseNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public CatalogFunction getFunction(ObjectPath tablePath)
      throws FunctionNotExistException, CatalogException {
    return realCatalog().getFunction(tablePath);
  }

  @Override
  public boolean functionExists(ObjectPath objectPath) throws CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void createFunction(ObjectPath objectPath, CatalogFunction catalogFunction, boolean b)
      throws FunctionAlreadyExistException, DatabaseNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void alterFunction(ObjectPath objectPath, CatalogFunction catalogFunction, boolean b)
      throws FunctionNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void dropFunction(ObjectPath objectPath, boolean b)
      throws FunctionNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public CatalogTableStatistics getTableStatistics(ObjectPath tablePath)
      throws TableNotExistException, CatalogException {
    return realCatalog().getTableStatistics(tablePath);
  }

  @Override
  public CatalogColumnStatistics getTableColumnStatistics(ObjectPath tablePath)
      throws TableNotExistException, CatalogException {
    return realCatalog().getTableColumnStatistics(tablePath);
  }

  @Override
  public CatalogTableStatistics getPartitionStatistics(
      ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
      throws PartitionNotExistException, CatalogException {
    return realCatalog().getPartitionStatistics(tablePath, partitionSpec);
  }

  @Override
  public CatalogColumnStatistics getPartitionColumnStatistics(
      ObjectPath tablePath, CatalogPartitionSpec partitionSpec)
      throws PartitionNotExistException, CatalogException {
    return realCatalog().getPartitionColumnStatistics(tablePath, partitionSpec);
  }

  @Override
  public void alterTableStatistics(
      ObjectPath objectPath, CatalogTableStatistics catalogTableStatistics, boolean b)
      throws TableNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void alterTableColumnStatistics(
      ObjectPath objectPath, CatalogColumnStatistics catalogColumnStatistics, boolean b)
      throws TableNotExistException, CatalogException, TablePartitionedException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void alterPartitionStatistics(
      ObjectPath objectPath,
      CatalogPartitionSpec catalogPartitionSpec,
      CatalogTableStatistics catalogTableStatistics,
      boolean b)
      throws PartitionNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  @Override
  public void alterPartitionColumnStatistics(
      ObjectPath objectPath,
      CatalogPartitionSpec catalogPartitionSpec,
      CatalogColumnStatistics catalogColumnStatistics,
      boolean b)
      throws PartitionNotExistException, CatalogException {
    throw new UnsupportedOperationException();
  }

  /**
   * Invalidates cached table metadata in the native Flink catalog after DDL operations.
   *
   * <p>Connectors that maintain an internal native catalog cache (e.g. Paimon's {@code
   * CachingCatalog}) must override {@link #invalidateNativeTableCache} to clear stale entries. This
   * method calls {@code invalidateNativeTableCache} with a best-effort approach — failures are
   * logged at DEBUG level and do not abort the DDL. It is always called <em>after</em> the
   * Gravitino DDL has succeeded, so the cache is only evicted once the source of truth has already
   * been updated.
   *
   * @param tablePath the table whose native cache entry should be dropped
   */
  protected void invalidateTable(ObjectPath tablePath) {
    try {
      invalidateNativeTableCache(tablePath);
    } catch (Exception e) {
      LOG.debug(
          "Failed to invalidate native catalog cache for table {} in catalog {}",
          tablePath,
          catalogName(),
          e);
    }
  }

  /**
   * Invalidates the native catalog cache for the given table. Default is a no-op.
   *
   * <p>Subclasses with an internal native catalog that caches table metadata (e.g. Paimon, Iceberg)
   * should override this method to evict the stale entry after a DDL operation completes.
   *
   * @param tablePath the table whose native cache entry should be dropped
   */
  protected void invalidateNativeTableCache(ObjectPath tablePath) {}

  protected CatalogBaseTable toFlinkTable(Table table, ObjectPath tablePath) {
    org.apache.flink.table.api.Schema.Builder builder = buildSchemaFromColumns(table.columns());
    Optional<List<String>> flinkPrimaryKey = getFlinkPrimaryKey(table);
    flinkPrimaryKey.ifPresent(builder::primaryKey);
    Map<String, String> tableProperties =
        PropertyUtils.propertiesWithSecrets(table.properties(), table::supportsSecrets);
    Map<String, String> flinkTableProperties =
        new HashMap<>(
            schemaAndTablePropertiesConverter.toFlinkTableProperties(
                catalogOptions, tableProperties, tablePath));
    flinkTableProperties.putAll(fromGravitinoDistribution(table.distribution()));
    List<String> partitionKeys = partitionConverter.toFlinkPartitionKeys(table.partitioning());
    CatalogTable baseTable =
        newCatalogTable(builder.build(), table.comment(), partitionKeys, flinkTableProperties);
    return enrichCatalogTable(baseTable, tablePath);
  }

  /**
   * Hook for subclasses to enrich or replace the plain {@link CatalogTable} built from Gravitino
   * metadata with a connector-native representation.
   *
   * <p>The default implementation returns the table unchanged. Connector-specific subclasses (e.g.
   * {@code GravitinoPaimonCatalog}) can override this method to return a native table object that
   * carries additional runtime context required by the underlying engine — for example, Paimon's
   * {@code DataCatalogTable} with a non-null {@code CatalogEnvironment} that enables {@code
   * AddPartitionCommitCallback} registration on write.
   *
   * <p>This hook is called <em>after</em> Gravitino authorization has already been enforced in
   * {@link #getTable(ObjectPath)}, so implementations do not need to repeat auth checks.
   *
   * @param table the plain {@link CatalogTable} built from Gravitino metadata
   * @param tablePath the object path of the table
   * @return the (possibly enriched) {@link CatalogBaseTable} to return to Flink
   * @throws CatalogException if enrichment fails due to a catalog-level error
   */
  protected CatalogBaseTable enrichCatalogTable(CatalogTable table, ObjectPath tablePath) {
    return table;
  }

  /**
   * Create a {@link CatalogTable} using this catalog's Flink version's constructor and behavior.
   * Public so version-independent test/integration-test code can build fixtures without knowing
   * which Flink minor is active.
   *
   * @param schema table schema
   * @param comment table comment
   * @param partitionKeys partition column names
   * @param options table options
   * @return a version-compatible catalog table
   */
  public CatalogTable newCatalogTable(
      org.apache.flink.table.api.Schema schema,
      String comment,
      List<String> partitionKeys,
      Map<String, String> options) {
    return catalogCompat().createCatalogTable(schema, comment, partitionKeys, options);
  }

  // Every concrete, version-specific catalog entry class overrides this hook because the
  // catalog/table API differs per Flink minor; there is no version-agnostic default.
  protected abstract CatalogCompat catalogCompat();

  private static Optional<List<String>> getFlinkPrimaryKey(Table table) {
    List<Index> primaryKeyList =
        Arrays.stream(table.index())
            .filter(index -> index.type() == Index.IndexType.PRIMARY_KEY)
            .collect(Collectors.toList());
    if (primaryKeyList.isEmpty()) {
      return Optional.empty();
    }
    Preconditions.checkArgument(
        primaryKeyList.size() == 1, "More than one primary key is not supported.");
    List<String> primaryKeyFieldList =
        Arrays.stream(primaryKeyList.get(0).fieldNames())
            .map(
                fieldNames -> {
                  Preconditions.checkArgument(
                      fieldNames.length == 1, "The primary key columns should not be nested.");
                  return fieldNames[0];
                })
            .collect(Collectors.toList());
    Preconditions.checkArgument(
        !primaryKeyFieldList.isEmpty(), "The primary key must contain at least one field.");
    return Optional.of(primaryKeyFieldList);
  }

  /**
   * Returns whether this catalog can store a table as a Flink generic table, which serializes the
   * full Flink schema, including computed columns, metadata columns and watermarks, into {@code
   * flink.*} properties. Only the Hive catalog can.
   *
   * @return true if generic tables are supported, false by default
   */
  protected boolean supportsGenericTables() {
    return false;
  }

  /**
   * Rejects computed columns, metadata columns and watermarks, which the Gravitino column model
   * cannot represent. Storing them anyway would turn each such column into a plain physical column
   * and drop the watermark, without any error. This path serves Paimon, Iceberg and JDBC tables,
   * and Hive tables with {@code 'connector'='hive'}.
   *
   * @param resolvedTable the resolved create-table request
   */
  private void rejectUnsupportedSchemaElements(ResolvedCatalogBaseTable<?> resolvedTable) {
    for (org.apache.flink.table.catalog.Column column :
        resolvedTable.getResolvedSchema().getColumns()) {
      rejectUnsupportedColumn(column);
    }
    List<WatermarkSpec> watermarks = resolvedTable.getResolvedSchema().getWatermarkSpecs();
    if (!watermarks.isEmpty()) {
      // Flink allows at most one watermark per table.
      throw new UnsupportedOperationException(
          String.format(
              "The watermark on column '%s' cannot be stored in the Gravitino catalog '%s'.%s",
              watermarks.get(0).getRowtimeAttribute(), getName(), genericTableAdvice()));
    }
  }

  /**
   * Rejects a computed or metadata column. Shared by createTable and the add-column path of
   * alterTable.
   *
   * @param column the column to validate
   */
  private void rejectUnsupportedColumn(org.apache.flink.table.catalog.Column column) {
    String kind;
    if (column instanceof org.apache.flink.table.catalog.Column.ComputedColumn) {
      kind = "computed";
    } else if (column instanceof org.apache.flink.table.catalog.Column.MetadataColumn) {
      kind = "metadata";
    } else {
      return;
    }
    throw new UnsupportedOperationException(
        String.format(
            "Column '%s' is a %s column, which cannot be stored in the Gravitino catalog '%s'.%s",
            column.getName(), kind, getName(), genericTableAdvice()));
  }

  private String genericTableAdvice() {
    return supportsGenericTables()
        ? " To keep it, create the table as a Flink generic table, with a 'connector' other than"
            + " 'hive'."
        : "";
  }

  private Column toGravitinoColumn(org.apache.flink.table.catalog.Column column) {
    return Column.of(
        column.getName(),
        toGravitinoType(column.getDataType().getLogicalType()),
        column.getComment().orElse(null),
        column.getDataType().getLogicalType().isNullable(),
        false,
        null);
  }

  private static void removeProperty(
      org.apache.flink.table.catalog.TableChange.ResetOption change, List<TableChange> changes) {
    changes.add(TableChange.removeProperty(change.getKey()));
  }

  private static void setProperty(
      org.apache.flink.table.catalog.TableChange.SetOption change, List<TableChange> changes) {
    changes.add(TableChange.setProperty(change.getKey(), change.getValue()));
  }

  private static void dropColumn(
      org.apache.flink.table.catalog.TableChange.DropColumn change, List<TableChange> changes) {
    changes.add(TableChange.deleteColumn(new String[] {change.getColumnName()}, true));
  }

  private void addColumn(
      org.apache.flink.table.catalog.TableChange.AddColumn change, List<TableChange> changes) {
    // ALTER TABLE t ADD b AS a + 1 (or a METADATA column) arrives here as a non-physical column.
    rejectUnsupportedColumn(change.getColumn());
    changes.add(
        TableChange.addColumn(
            new String[] {change.getColumn().getName()},
            toGravitinoType(change.getColumn().getDataType().getLogicalType()),
            change.getColumn().getComment().orElse(null),
            TableUtils.toGravitinoColumnPosition(change.getPosition())));
  }

  private void modifyColumn(
      org.apache.flink.table.catalog.TableChange change, List<TableChange> changes) {
    if (change instanceof org.apache.flink.table.catalog.TableChange.ModifyColumnName) {
      org.apache.flink.table.catalog.TableChange.ModifyColumnName modifyColumnName =
          (org.apache.flink.table.catalog.TableChange.ModifyColumnName) change;
      changes.add(
          TableChange.renameColumn(
              new String[] {modifyColumnName.getOldColumnName()},
              modifyColumnName.getNewColumnName()));
    } else if (change
        instanceof org.apache.flink.table.catalog.TableChange.ModifyPhysicalColumnType) {
      org.apache.flink.table.catalog.TableChange.ModifyPhysicalColumnType modifyColumnType =
          (org.apache.flink.table.catalog.TableChange.ModifyPhysicalColumnType) change;
      changes.add(
          TableChange.updateColumnType(
              new String[] {modifyColumnType.getOldColumn().getName()},
              toGravitinoType(modifyColumnType.getNewType().getLogicalType())));
    } else if (change instanceof org.apache.flink.table.catalog.TableChange.ModifyColumnPosition) {
      org.apache.flink.table.catalog.TableChange.ModifyColumnPosition modifyColumnPosition =
          (org.apache.flink.table.catalog.TableChange.ModifyColumnPosition) change;
      changes.add(
          TableChange.updateColumnPosition(
              new String[] {modifyColumnPosition.getOldColumn().getName()},
              TableUtils.toGravitinoColumnPosition(modifyColumnPosition.getNewPosition())));
    } else if (change instanceof org.apache.flink.table.catalog.TableChange.ModifyColumnComment) {
      org.apache.flink.table.catalog.TableChange.ModifyColumnComment modifyColumnComment =
          (org.apache.flink.table.catalog.TableChange.ModifyColumnComment) change;
      changes.add(
          TableChange.updateColumnComment(
              new String[] {modifyColumnComment.getOldColumn().getName()},
              modifyColumnComment.getNewComment()));
    } else {
      throw new IllegalArgumentException(
          String.format("Not support ModifyColumn : %s", change.getClass()));
    }
  }

  /**
   * Applies the given table changes to the underlying Gravitino table, skipping the call when there
   * is nothing to change.
   *
   * <p>When {@code changes} is empty the resolved table already matches the existing one (for
   * example, re-applying the same options or a comment-only alter with an unchanged comment).
   * Gravitino's {@code TableUpdatesRequest.validate} rejects an empty update list with "updates
   * must not be empty", so a no-op alter must be skipped rather than forwarded.
   *
   * @param identifier the identifier of the table to alter
   * @param changes the Gravitino table changes to apply
   * @return {@code true} if the alter was forwarded to Gravitino, {@code false} if it was skipped
   *     because there was nothing to change
   */
  private boolean alterGravitinoTable(NameIdentifier identifier, TableChange[] changes) {
    if (changes.length == 0) {
      return false;
    }
    try {
      catalog().asTableCatalog().alterTable(identifier, changes);
      return true;
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  @VisibleForTesting
  static TableChange[] getGravitinoTableChanges(
      CatalogBaseTable existingTable, CatalogBaseTable newTable) {
    Preconditions.checkArgument(
        newTable.getComment() != null, "The new comment should not be null");
    List<TableChange> changes = Lists.newArrayList();
    if (!Objects.equals(newTable.getComment(), existingTable.getComment())) {
      changes.add(TableChange.updateComment(newTable.getComment()));
    }
    return changes.toArray(new TableChange[0]);
  }

  @VisibleForTesting
  TableChange[] getGravitinoTableChanges(
      List<org.apache.flink.table.catalog.TableChange> tableChanges) {
    List<TableChange> changes = Lists.newArrayList();
    for (org.apache.flink.table.catalog.TableChange change : tableChanges) {
      if (change instanceof org.apache.flink.table.catalog.TableChange.AddColumn) {
        addColumn((org.apache.flink.table.catalog.TableChange.AddColumn) change, changes);
      } else if (change instanceof org.apache.flink.table.catalog.TableChange.DropColumn) {
        dropColumn((org.apache.flink.table.catalog.TableChange.DropColumn) change, changes);
      } else if (change instanceof org.apache.flink.table.catalog.TableChange.ModifyColumn) {
        modifyColumn(change, changes);
      } else if (change instanceof org.apache.flink.table.catalog.TableChange.SetOption) {
        setProperty((org.apache.flink.table.catalog.TableChange.SetOption) change, changes);
      } else if (change instanceof org.apache.flink.table.catalog.TableChange.ResetOption) {
        removeProperty((org.apache.flink.table.catalog.TableChange.ResetOption) change, changes);
      } else {
        throw new UnsupportedOperationException(
            String.format("Not supported change : %s", change.getClass()));
      }
    }
    return changes.toArray(new TableChange[0]);
  }

  @VisibleForTesting
  static SchemaChange[] getSchemaChange(CatalogDatabase current, CatalogDatabase updated) {
    Map<String, String> currentProperties = current.getProperties();
    Map<String, String> updatedProperties = updated.getProperties();

    List<SchemaChange> schemaChanges = Lists.newArrayList();
    MapDifference<String, String> difference =
        Maps.difference(currentProperties, updatedProperties);
    difference
        .entriesOnlyOnLeft()
        .forEach((key, value) -> schemaChanges.add(SchemaChange.removeProperty(key)));
    difference
        .entriesOnlyOnRight()
        .forEach((key, value) -> schemaChanges.add(SchemaChange.setProperty(key, value)));
    difference
        .entriesDiffering()
        .forEach(
            (key, value) -> {
              schemaChanges.add(SchemaChange.setProperty(key, value.rightValue()));
            });
    return schemaChanges.toArray(new SchemaChange[0]);
  }

  /**
   * Loads the entity at {@code tablePath} as a Flink {@link CatalogView} if it is a view in the
   * underlying ViewCatalog. Throws {@link TableNotExistException} if no view is found (or if the
   * catalog does not support views).
   */
  protected CatalogBaseTable loadViewOrThrow(ObjectPath tablePath) throws TableNotExistException {
    NameIdentifier ident =
        NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    try {
      View view = catalog().asViewCatalog().loadView(ident);
      return toFlinkView(view);
    } catch (NoSuchViewException | NoSuchSchemaException e) {
      throw new TableNotExistException(catalogName(), tablePath, e);
    } catch (UnsupportedOperationException e) {
      LOG.debug(
          "Catalog {} does not support views; treating {} as not found",
          catalogName(),
          tablePath,
          e);
      throw new TableNotExistException(catalogName(), tablePath, e);
    } catch (Exception e) {
      throw new CatalogException(e);
    } finally {
      CatalogManagerHold.keepAlive(this);
    }
  }

  /**
   * Returns the ordered list of SQL dialects to try when loading a view. The first dialect with an
   * available representation wins. Subclasses may override to change the fallback order. Must be
   * consistent with the dialects stored by {@link #buildViewRepresentations}.
   */
  protected List<String> viewDialectFallbackOrder() {
    return Arrays.asList(Dialects.FLINK, Dialects.HIVE);
  }

  /**
   * Converts a Gravitino {@link View} to a Flink {@link CatalogView}.
   *
   * @param view The Gravitino view to convert.
   * @return The corresponding Flink CatalogView.
   */
  protected CatalogView toFlinkView(View view) {
    org.apache.flink.table.api.Schema.Builder builder = buildSchemaFromColumns(view.columns());
    List<String> dialects = viewDialectFallbackOrder();
    String sql =
        dialects.stream()
            .map(d -> view.sqlFor(d).map(SQLRepresentation::sql))
            .filter(Optional::isPresent)
            .map(Optional::get)
            .findFirst()
            .orElseThrow(
                () ->
                    new CatalogException(
                        String.format(
                            "View '%s' in catalog '%s' has no SQL representation for dialects %s",
                            view.name(), catalogName(), dialects)));

    Map<String, String> properties = viewPropertiesWithSecrets(view);
    return CatalogView.of(builder.build(), view.comment(), sql, sql, properties);
  }

  private static Map<String, String> viewPropertiesWithSecrets(View view) {
    return Collections.unmodifiableMap(
        PropertyUtils.propertiesWithSecrets(view.properties(), view::supportsSecrets));
  }

  @VisibleForTesting
  ViewChange[] toReplaceViewChange(
      CatalogBaseTable existingView, ResolvedCatalogView newView, String dialect) {
    return toReplaceViewChange(
        existingView, newView, buildSqlRepresentation(dialect, newView.getExpandedQuery()));
  }

  @VisibleForTesting
  ViewChange[] toReplaceViewChange(
      CatalogBaseTable existingView,
      ResolvedCatalogView newView,
      Representation[] representations) {
    return new ViewChange[] {
      ViewChange.replaceView(
          toGravitinoColumns(newView), representations, null, null, newView.getComment())
    };
  }

  @VisibleForTesting
  ViewChange[] toReplaceViewChange(
      List<org.apache.flink.table.catalog.TableChange> tableChanges,
      ResolvedCatalogView newView,
      String dialect) {
    return toReplaceViewChange(
        tableChanges, newView, buildSqlRepresentation(dialect, newView.getExpandedQuery()));
  }

  @VisibleForTesting
  ViewChange[] toReplaceViewChange(
      List<org.apache.flink.table.catalog.TableChange> tableChanges,
      ResolvedCatalogView newView,
      Representation[] representations) {
    List<ViewChange> changes = Lists.newArrayList();
    boolean needsBodyReplace = false;

    for (org.apache.flink.table.catalog.TableChange change : tableChanges) {
      if (change instanceof org.apache.flink.table.catalog.TableChange.SetOption) {
        org.apache.flink.table.catalog.TableChange.SetOption setOption =
            (org.apache.flink.table.catalog.TableChange.SetOption) change;
        changes.add(ViewChange.setProperty(setOption.getKey(), setOption.getValue()));
      } else if (change instanceof org.apache.flink.table.catalog.TableChange.ResetOption) {
        org.apache.flink.table.catalog.TableChange.ResetOption resetOption =
            (org.apache.flink.table.catalog.TableChange.ResetOption) change;
        changes.add(ViewChange.removeProperty(resetOption.getKey()));
      } else {
        LOG.warn(
            "Unrecognized TableChange type {} for view alter; triggering full ReplaceView",
            change.getClass().getSimpleName());
        needsBodyReplace = true;
      }
    }

    if (needsBodyReplace) {
      changes.add(
          ViewChange.replaceView(
              toGravitinoColumns(newView), representations, null, null, newView.getComment()));
    }

    return changes.toArray(new ViewChange[0]);
  }

  private Column[] toGravitinoColumns(ResolvedCatalogView view) {
    return view.getResolvedSchema().getColumns().stream()
        .map(this::toGravitinoColumn)
        .toArray(Column[]::new);
  }

  /**
   * Builds a Flink {@link org.apache.flink.table.api.Schema.Builder} from Gravitino columns.
   *
   * @param columns the Gravitino column definitions
   * @return a Flink schema builder populated with the given columns
   */
  protected org.apache.flink.table.api.Schema.Builder buildSchemaFromColumns(Column[] columns) {
    org.apache.flink.table.api.Schema.Builder builder =
        org.apache.flink.table.api.Schema.newBuilder();
    for (Column column : columns) {
      DataType flinkType = toFlinkType(column.dataType());
      builder
          .column(column.name(), column.nullable() ? flinkType.nullable() : flinkType.notNull())
          .withComment(column.comment());
    }
    return builder;
  }

  /**
   * Builds the SQL representations to store when creating or replacing a view. Subclasses may
   * override to include additional dialect representations. The returned array must contain at
   * least one representation whose dialect appears in {@link #viewDialectFallbackOrder()}.
   *
   * @param view the resolved Flink view being created or replaced
   * @return representations to pass to the Gravitino view catalog API
   */
  protected Representation[] buildViewRepresentations(ResolvedCatalogView view) {
    return buildSqlRepresentation(Dialects.FLINK, view.getExpandedQuery());
  }

  /**
   * Builds a single-element {@link Representation} array for the given dialect and SQL text.
   *
   * @param dialect the SQL dialect identifier (see {@link Dialects})
   * @param sql the SQL text of the view
   * @return a single-element array containing the built {@link SQLRepresentation}
   */
  protected static Representation[] buildSqlRepresentation(String dialect, String sql) {
    return new Representation[] {
      SQLRepresentation.builder().withDialect(dialect).withSql(sql).build()
    };
  }

  protected Catalog catalog() {
    GravitinoCatalogManager manager = managerForCatalog();
    // Cache the handle for the manager that loaded it because the handle uses that REST client.
    LoadedCatalog loaded = loadedCatalog;
    if (loaded == null || loaded.manager != manager) {
      synchronized (this) {
        manager = managerForCatalogLocked();
        loaded = loadedCatalog;
        if (loaded == null || loaded.manager != manager) {
          loaded = new LoadedCatalog(manager, manager.getGravitinoCatalogInfo(getName()));
          loadedCatalog = loaded;
        }
      }
    }
    return loaded.catalog;
  }

  protected String catalogName() {
    return getName();
  }

  protected Distribution toGravitinoDistribution(Map<String, String> properties) {
    return Distributions.NONE;
  }

  protected Map<String, String> fromGravitinoDistribution(Distribution distribution) {
    return Collections.emptyMap();
  }

  private GravitinoCatalogManager managerForCatalog() {
    CatalogManagerHold hold = managerHold;
    if (hold != null && !closed) {
      return hold.manager();
    }
    synchronized (this) {
      return managerForCatalogLocked();
    }
  }

  /** Must be called with {@code this} monitor held. */
  private GravitinoCatalogManager managerForCatalogLocked() {
    Preconditions.checkState(!closed || opening, "Catalog %s is closed", getName());
    if (opening && openingHold != null) {
      return openingHold.manager();
    }
    CatalogManagerHold hold = managerHold;
    if (hold == null && opened) {
      // A native-only open can precede installation of the Gravitino catalog store.
      hold = bindManager(true);
      managerHold = hold;
    }
    if (hold != null) {
      return hold.manager();
    }
    CatalogManagerBinding binding = storeBinding;
    return binding == null
        ? GravitinoCatalogManager.get()
        : GravitinoCatalogManager.registeredFor(binding);
  }

  @Nullable
  private CatalogManagerHold bindManager(boolean required) {
    CatalogManagerHold hold =
        GravitinoCatalogManager.retainRegistered(this, required, storeBinding, managerBinding);
    if (hold != null) {
      managerBinding = hold.manager().configurationBinding();
    }
    return hold;
  }

  private void markClosed() {
    closed = true;
    opened = false;
    loadedCatalog = null;
  }

  private void releaseManagerHold() {
    CatalogManagerHold hold = managerHold;
    if (hold != null) {
      managerHold = null;
      hold.close();
    }
  }

  /** A Gravitino catalog handle together with the manager that loaded it. */
  private static final class LoadedCatalog {
    private final GravitinoCatalogManager manager;
    private final Catalog catalog;

    private LoadedCatalog(GravitinoCatalogManager manager, Catalog catalog) {
      this.manager = manager;
      this.catalog = catalog;
    }
  }
}
