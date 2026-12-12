/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */
package org.apache.gravitino.catalog.lakehouse.lance;

import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_ALLOW_EXTERNAL_TABLE_PURGE;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_CREATION_MODE;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_REGISTER;
import static org.apache.gravitino.rel.Column.DEFAULT_VALUE_NOT_SET;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.ManagedSchemaOperations;
import org.apache.gravitino.catalog.ManagedTableOperations;
import org.apache.gravitino.catalog.lakehouse.generic.GenericCatalogPropertiesMetadata;
import org.apache.gravitino.connector.GenericColumn;
import org.apache.gravitino.connector.GenericTable;
import org.apache.gravitino.connector.SupportsSchemas;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.exceptions.UnsupportedTableStorageException;
import org.apache.gravitino.lance.common.ops.gravitino.LanceDataTypeConverter;
import org.apache.gravitino.lance.common.utils.LanceConstants;
import org.apache.gravitino.lance.common.utils.LancePropertiesUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.relational.utils.ExceptionUtils;
import org.apache.gravitino.utils.ExceptionMessages;
import org.apache.gravitino.utils.PrincipalUtils;
import org.lance.Dataset;
import org.lance.ReadOptions;
import org.lance.Session;
import org.lance.WriteDatasetBuilder;
import org.lance.WriteParams;
import org.lance.index.DistanceType;
import org.lance.index.IndexOptions;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.vector.VectorIndexParams;
import org.lance.schema.ColumnAlteration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LanceTableOperations extends ManagedTableOperations implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(LanceTableOperations.class);

  /**
   * Max attempts for the optimistic-locked repair-on-load {@code store.update}. Concurrent loads
   * can repair the same table at once; the loser of the version CAS re-reads and retries.
   */
  private static final int REPAIR_UPDATE_MAX_ATTEMPTS = 5;

  /** Lower bound (inclusive) of the randomized backoff slept between lost-CAS retries. */
  private static final long REPAIR_RETRY_MIN_BACKOFF_MS = 10;

  /** Upper bound (inclusive) of the randomized backoff slept between lost-CAS retries. */
  private static final long REPAIR_RETRY_MAX_BACKOFF_MS = 100;

  public enum CreationMode {
    CREATE,
    EXIST_OK,
    OVERWRITE
  }

  /**
   * Reports whether a Lance table removal also deleted its underlying dataset.
   *
   * <p>The catalog uses this outcome to avoid handing a location back to a {@code
   * TableLocationProvider} for storage reclamation when only metadata was removed.
   */
  public enum RemovalOutcome {
    /** The table did not exist. */
    NOT_FOUND,
    /** Only table metadata was removed; storage at the table location was not deleted. */
    METADATA_ONLY,
    /** Both table metadata and the underlying Lance dataset were deleted. */
    DATA_DELETED
  }

  /**
   * Controls when Gravitino refreshes a Lance table's stored columns from the underlying dataset.
   *
   * <p>{@link #DECLARED_AND_EMPTY} is the default. It covers two complementary repair cases:
   *
   * <ul>
   *   <li><b>Declared tables</b> ({@code lance.declared=true}): metadata-only tables whose schema
   *       has not yet been written to Gravitino (e.g. Spark staged-create flow).
   *   <li><b>Empty stored columns</b>: tables where Gravitino has no column metadata but the Lance
   *       dataset at the table's location already carries a real schema (e.g. tables registered via
   *       the register-table path before schema was captured).
   * </ul>
   *
   * <p><b>Zero-column Lance dataset:</b> when the dataset has no columns, Gravitino records the
   * checked dataset version ({@code lance.version}) without modifying stored columns. Subsequent
   * {@code loadTable} calls skip the dataset open because the stored version acts as a "confirmed
   * empty" marker. The dataset is re-examined only after the stored version changes (for example
   * via an explicit {@code alterTable}) or when the mode is switched to {@link #VERSION_CHECK}.
   */
  public enum SchemaRefreshMode {
    /**
     * Default mode. Refreshes stored columns from the Lance dataset for declared tables ({@code
     * lance.declared=true}) and for tables whose Gravitino column list is empty. Also repairs
     * empty-column tables that were registered before their schema was captured.
     */
    DECLARED_AND_EMPTY,
    /**
     * Opens the Lance dataset on every {@code loadTable}, compares the dataset version with the
     * stored {@code lance.version}, and refreshes columns when the version has changed. The version
     * is the sole gating factor: if the version is unchanged the schema read is skipped even when
     * stored columns are empty.
     */
    VERSION_CHECK
  }

  private final EntityStore store;

  private final ManagedSchemaOperations schemaOps;

  private final IdGenerator idGenerator;

  private final ReentrantReadWriteLock sessionLock = new ReentrantReadWriteLock();

  private final Object sessionInitLock = new Object();

  private volatile Map<String, String> catalogProperties = Map.of();

  private volatile Session lanceSession;

  private volatile boolean isClosed = false;

  public LanceTableOperations(
      EntityStore store, ManagedSchemaOperations schemaOps, IdGenerator idGenerator) {
    this.store = store;
    this.schemaOps = schemaOps;
    this.idGenerator = idGenerator;
  }

  @Override
  protected EntityStore store() {
    return store;
  }

  @Override
  protected SupportsSchemas schemas() {
    return schemaOps;
  }

  @Override
  protected IdGenerator idGenerator() {
    return idGenerator;
  }

  /**
   * Sets the catalog properties used to resolve Lance storage defaults and session cache settings
   * at runtime. Cache size properties take effect upon the initial creation of the Lance session.
   *
   * @param catalogProperties the catalog properties
   */
  public void setCatalogProperties(Map<String, String> catalogProperties) {
    // A copy that tolerates a null value, not ImmutableMap.copyOf, which throws on one. Nothing
    // upstream rejects a catalog property whose value is null, and the generic catalog hands this
    // map on unchanged, so copying it strictly here would fail every table operation on such a
    // catalog rather than the one property that is null.
    this.catalogProperties =
        catalogProperties == null
            ? Map.of()
            : Collections.unmodifiableMap(Maps.newHashMap(catalogProperties));
  }

  /** Closes the Lance session cache and releases associated native memory. */
  @Override
  public void close() {
    sessionLock.writeLock().lock();
    try {
      isClosed = true;
      if (lanceSession != null && !lanceSession.isClosed()) {
        try {
          lanceSession.close();
        } catch (Exception e) {
          LOG.warn("Failed to close Lance session", e);
        }
      }
    } finally {
      sessionLock.writeLock().unlock();
    }
  }

  @Override
  public Table loadTable(NameIdentifier ident) throws NoSuchTableException {
    return loadTableInternal(ident, false);
  }

  /**
   * Returns the table metadata stored in Gravitino without opening the Lance dataset.
   *
   * @param ident the table identifier
   * @return the stored table metadata
   * @throws NoSuchTableException if the table does not exist
   */
  @Override
  public Table loadStoredTable(NameIdentifier ident) throws NoSuchTableException {
    return super.loadTable(ident);
  }

  @Override
  public Table createTable(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitions,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    String location = properties.get(Table.PROPERTY_LOCATION);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(location), "Table location must be specified");

    // Extract creation mode from properties
    CreationMode mode =
        Optional.ofNullable(properties.get(LANCE_CREATION_MODE))
            .map(CreationMode::valueOf)
            .orElse(CreationMode.CREATE);

    boolean register =
        Optional.ofNullable(properties.get(LANCE_TABLE_REGISTER))
            .map(Boolean::parseBoolean)
            .orElse(false);

    // Handle EXIST_OK mode - check if table exists first
    if (mode == CreationMode.EXIST_OK) {
      Preconditions.checkArgument(
          !register, "EXIST_OK mode is not supported for register operation");

      try {
        Table table = super.loadTable(ident);
        validateLanceTable(ident, table);
        return table;
      } catch (NoSuchTableException e) {
        // Table doesn't exist, proceed with creation
      }
    }

    if (register) {
      if (mode == CreationMode.CREATE) {
        // Check metadata before accessing storage so an existing name consistently reports a
        // conflict. The final strict insert still detects a concurrent registration.
        try {
          if (store().exists(ident, Entity.EntityType.TABLE)) {
            throw new TableAlreadyExistsException("Table %s already exists", ident);
          }
        } catch (IOException e) {
          throw ExceptionMessages.wrap("Failed to check existence of table " + ident, e);
        }
      }
      // Validate before OVERWRITE can remove existing metadata or managed data.
      validateExistingDatasetLocation(ident, location, properties);
    }

    // A new hdfs or viewfs dataset cannot be created, and an OVERWRITE targeting hdfs or viewfs
    // (including a declared overwrite) must fail before looking up or purging an existing table.
    boolean declaredOnly =
        Optional.ofNullable(properties.get(LanceConstants.LANCE_TABLE_DECLARED))
            .map(Boolean::parseBoolean)
            .orElse(false);
    if (!register && (!declaredOnly || mode == CreationMode.OVERWRITE)) {
      rejectUnsupportedDistributedFileSystem(location);
    }

    // Handle OVERWRITE mode - drop existing table if present
    if (mode == CreationMode.OVERWRITE) {
      if (register) {
        dropExternalTableForRegistration(ident);
      } else {
        purgeTable(ident);
      }
    }

    // Now create the table (for all modes after handling above)
    return createTableInternal(
        ident,
        columns,
        comment,
        properties,
        partitions,
        distribution,
        sortOrders,
        indexes,
        register,
        location);
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes)
      throws NoSuchSchemaException, TableAlreadyExistsException {

    // Hydrate an empty stored schema before changing the dataset. Otherwise this method can write
    // the latest lance.version while leaving columns empty, making that incomplete metadata look
    // like a zero-column schema already confirmed at the same version.
    Table loadedTable = loadTableInternal(ident, true);
    boolean unhydratedSchema =
        isDeclaredOnly(loadedTable)
            || (loadedTable.columns().length == 0
                && StringUtils.isBlank(
                    loadedTable.properties().get(LanceConstants.LANCE_TABLE_VERSION)));
    if (unhydratedSchema) {
      throw new IllegalStateException(
          "Cannot alter Lance table "
              + ident
              + " because its dataset schema is not initialized or could not be loaded");
    }
    long version = handleLanceTableChange(loadedTable, changes);
    // After making changes to the Lance dataset, we need to update the table metadata in
    // Gravitino. If there's any failure during this process, the code will throw an exception
    // and the update won't be applied in Gravitino.
    TableChange[] metadataChanges = Arrays.copyOf(changes, changes.length + 1);
    metadataChanges[changes.length] =
        TableChange.setProperty(LanceConstants.LANCE_TABLE_VERSION, String.valueOf(version));
    return super.alterTable(ident, metadataChanges);
  }

  @Override
  public boolean purgeTable(NameIdentifier ident) {
    return purgeTableWithOutcome(ident) != RemovalOutcome.NOT_FOUND;
  }

  /**
   * Purges a Lance table and reports whether the underlying dataset was deleted.
   *
   * <p>A declared table on {@code hdfs} or {@code viewfs} removes only metadata and returns {@link
   * RemovalOutcome#METADATA_ONLY} so the catalog does not hand its location back for storage
   * reclamation.
   *
   * @param ident the table identifier
   * @return the removal outcome
   */
  public RemovalOutcome purgeTableWithOutcome(NameIdentifier ident) {
    try {
      // Use super.loadTable to avoid triggering an unnecessary schema-refresh (which may open the
      // dataset) for a table that is about to be deleted anyway.
      Table table = super.loadTable(ident);
      validateLanceTable(ident, table);
      boolean external = LancePropertiesUtils.isExternalTable(table.properties());
      if (external
          && !Boolean.parseBoolean(catalogProperties.get(LANCE_ALLOW_EXTERNAL_TABLE_PURGE))) {
        throw new UnsupportedOperationException(
            "Purging external Lance tables is disabled. Use dropTable or Lance REST deregister"
                + " to remove metadata only. A catalog administrator may enable "
                + LANCE_ALLOW_EXTERNAL_TABLE_PURGE
                + " to allow physical deletion of external data.");
      }
      boolean declaredDistributed = isDeclaredDistributedLocation(table);
      // Reject before metadata removal. A managed purge and an allowed external purge both delete
      // the dataset after the metadata row is gone, except for a declared hdfs or viewfs table
      // which only removes metadata.
      if (!declaredDistributed) {
        rejectUnsupportedDistributedFileSystem(table.properties().get(Table.PROPERTY_LOCATION));
      }

      // NOTE: the two steps below (metadata removal and dataset deletion) are NOT atomic.
      // If the process crashes between them, the entity-store record will be gone but the
      // Lance dataset will still exist on storage (orphaned data), or vice-versa. There is
      // currently no recovery mechanism for this window.
      boolean purged = super.dropTable(ident);
      if (!purged) {
        return RemovalOutcome.NOT_FOUND;
      }
      if (declaredDistributed) {
        return RemovalOutcome.METADATA_ONLY;
      }

      dropLanceDataset(table);
      return RemovalOutcome.DATA_DELETED;

    } catch (NoSuchTableException e) {
      return RemovalOutcome.NOT_FOUND;
    } catch (IllegalArgumentException | UnsupportedOperationException e) {
      throw e;
    } catch (OptimisticLockException e) {
      // The table metadata conflicted with a concurrent writer, e.g. a lock wait timeout, and was
      // not changed, so the dataset is kept and the operation can be retried.
      throw e;
    } catch (Exception e) {
      throw ExceptionMessages.wrap("Failed to purge Lance dataset for table " + ident, e);
    }
  }

  @Override
  public boolean dropTable(NameIdentifier ident) {
    return dropTableWithOutcome(ident) != RemovalOutcome.NOT_FOUND;
  }

  /**
   * Drops a Lance table and reports whether the underlying dataset was deleted.
   *
   * <p>External tables and declared tables on {@code hdfs} or {@code viewfs} remove only metadata
   * and return {@link RemovalOutcome#METADATA_ONLY} so the catalog does not hand their locations
   * back for storage reclamation.
   *
   * @param ident the table identifier
   * @return the removal outcome
   */
  public RemovalOutcome dropTableWithOutcome(NameIdentifier ident) {
    try {
      // Use super.loadTable to skip schema-refresh overhead when dropping.
      Table table = super.loadTable(ident);
      validateLanceTable(ident, table);
      boolean external = LancePropertiesUtils.isExternalTable(table.properties());
      boolean declaredDistributed = isDeclaredDistributedLocation(table);
      // A declared hdfs or viewfs table has no server-side dataset deletion. Drop removes metadata.
      if (!external && !declaredDistributed) {
        rejectUnsupportedDistributedFileSystem(table.properties().get(Table.PROPERTY_LOCATION));
      }

      // NOTE: the two steps below (metadata removal and dataset deletion) are NOT atomic.
      // If the process crashes between them, the entity-store record will be gone but the
      // Lance dataset will still exist on storage (orphaned data), or vice-versa. There is
      // currently no recovery mechanism for this window.
      boolean dropped = super.dropTable(ident);
      if (!dropped) {
        return RemovalOutcome.NOT_FOUND;
      }
      if (external || declaredDistributed) {
        return RemovalOutcome.METADATA_ONLY;
      }

      dropLanceDataset(table);
      return RemovalOutcome.DATA_DELETED;

    } catch (NoSuchTableException e) {
      return RemovalOutcome.NOT_FOUND;
    } catch (IllegalArgumentException | UnsupportedTableStorageException e) {
      throw e;
    } catch (OptimisticLockException e) {
      // The table metadata conflicted with a concurrent writer, e.g. a lock wait timeout, and was
      // not changed, so the dataset is kept and the operation can be retried.
      throw e;
    } catch (Exception e) {
      throw ExceptionMessages.wrap("Failed to drop Lance dataset for table " + ident, e);
    }
  }

  private void dropLanceDataset(Table table) {
    String location = table.properties().get(Table.PROPERTY_LOCATION);
    Map<String, String> resolvedStorageOptions =
        LancePropertiesUtils.resolveLanceStorageOptions(catalogProperties, table.properties());
    rejectUnsupportedDistributedFileSystem(location);
    try {
      Dataset.drop(location, resolvedStorageOptions);
      LOG.info("Deleted Lance dataset at location {}", location);
    } catch (Exception e) {
      // Dataset.drop (native) throws IOException with "Not found:" when path doesn't exist.
      if (e instanceof IOException
          && e.getMessage() != null
          && e.getMessage().contains("Not found:")) {
        LOG.warn("Lance dataset at {} was already deleted, skipping.", location);
      } else {
        throw ExceptionMessages.wrap("Failed to delete Lance dataset at " + location, e);
      }
    }
  }

  private static void validateLanceTable(NameIdentifier ident, Table table) {
    if (!LancePropertiesUtils.isLanceTableFormat(
        table.properties().get(Table.PROPERTY_TABLE_FORMAT))) {
      throw new IllegalArgumentException("Table is not a Lance table: " + ident);
    }
  }

  // Package-private for testing
  Table createTableInternal(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitions,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes,
      boolean register,
      String location)
      throws NoSuchSchemaException, TableAlreadyExistsException {

    if (register) {
      properties = LancePropertiesUtils.normalizeTableProperties(properties);
      // Currently, register operation does not read the schema from the underlying Lance dataset.
      // So we can't get the version of the dataset here.
      return super.createTable(
          ident, columns, comment, properties, partitions, distribution, sortOrders, indexes);
    }

    // Check whether it's a metadata-only declare table operation.
    boolean declaredOnly =
        Optional.ofNullable(properties.get(LanceConstants.LANCE_TABLE_DECLARED))
            .map(Boolean::parseBoolean)
            .orElse(false);
    if (declaredOnly) {
      // For declare table, we just create the table metadata in Gravitino without creating the
      // underlying Lance dataset.
      return super.createTable(
          ident, columns, comment, properties, partitions, distribution, sortOrders, indexes);
    }

    Map<String, String> storageProps =
        LancePropertiesUtils.resolveLanceStorageOptions(catalogProperties, properties);
    try (Dataset ignored = createDataset(location, columns, storageProps)) {
      // Only create the table metadata in Gravitino after the Lance dataset is successfully
      // created.
      long datasetVersion = ignored.version();
      Map<String, String> updatedProperties =
          ImmutableMap.<String, String>builder()
              .putAll(properties)
              .put(LanceConstants.LANCE_TABLE_VERSION, String.valueOf(datasetVersion))
              .build();
      return super.createTable(
          ident,
          columns,
          comment,
          updatedProperties,
          partitions,
          distribution,
          sortOrders,
          indexes);
    } catch (NoSuchSchemaException e) {
      throw e;
    } catch (TableAlreadyExistsException | OptimisticLockException e) {
      // Metadata registration failed after creating the dataset. Attempt to remove it so a retry
      // can create it again; if cleanup fails, retain the registration error and cleanup failure.
      try {
        Dataset.drop(location, storageProps);
      } catch (Exception dropFailure) {
        // JNI can throw checked exceptions even though Dataset.drop declares none.
        LOG.warn(
            "Failed to drop the Lance dataset at {} after metadata registration failed",
            location,
            dropFailure);
        e.addSuppressed(dropFailure);
      }
      throw e;
    } catch (IllegalArgumentException e) {
      if (e.getMessage().contains("Dataset already exists")) {
        throw new TableAlreadyExistsException(
            e, "Lance dataset already exists at location %s", location);
      }
      throw e;
    } catch (UnsupportedTableStorageException e) {
      throw e;
    } catch (Exception e) {
      throw ExceptionMessages.wrap("Failed to create Lance dataset at location " + location, e);
    }
  }

  /**
   * Creates an empty Lance dataset for the columns. The Lance file format version is chosen from
   * the blob columns, because blob v2 and legacy blob each require a different version.
   */
  Dataset createDataset(String location, Column[] columns, Map<String, String> storageOptions) {
    rejectUnsupportedDistributedFileSystem(location);
    Schema schema = convertColumnsToArrowSchema(columns);
    WriteDatasetBuilder builder =
        Dataset.write()
            .schema(schema)
            .uri(location)
            .mode(WriteParams.WriteMode.CREATE)
            .storageOptions(storageOptions);
    LanceDataTypeConverter.requiredFileFormatVersion(schema.getFields())
        .ifPresent(builder::dataStorageVersion);
    return builder.execute();
  }

  private Schema convertColumnsToArrowSchema(Column[] columns) {
    List<Field> fields =
        Arrays.stream(columns)
            .map(
                col ->
                    LanceDataTypeConverter.CONVERTER.toArrowField(
                        col.name(), col.dataType(), col.nullable()))
            .collect(Collectors.toList());
    return new Schema(fields);
  }

  private Table loadTableInternal(NameIdentifier ident, boolean forAlter) {
    Table table = super.loadTable(ident);
    // Spark staged create can write the actual schema only to the Lance dataset path. Refresh
    // Gravitino metadata when the stored table is declared-only, empty, or configured to track
    // Lance dataset versions.
    boolean declaredOnly = isDeclaredOnly(table);
    boolean emptySchema = table.columns().length == 0;
    SchemaRefreshMode refreshMode = schemaRefreshMode();
    if (!declaredOnly && !emptySchema && refreshMode == SchemaRefreshMode.DECLARED_AND_EMPTY) {
      return table;
    }
    // Empty-schema table that was already confirmed against a stored version: skip the dataset
    // open during ordinary loads. An alter must recheck it so an externally initialized schema is
    // hydrated before the latest dataset version is persisted.
    if (!forAlter
        && !declaredOnly
        && emptySchema
        && StringUtils.isNotBlank(table.properties().get(LanceConstants.LANCE_TABLE_VERSION))
        && refreshMode == SchemaRefreshMode.DECLARED_AND_EMPTY) {
      return table;
    }

    String location = table.properties().get(Table.PROPERTY_LOCATION);
    if (StringUtils.isBlank(location)) {
      return table;
    }

    Map<String, String> storageOptions =
        LancePropertiesUtils.resolveLanceStorageOptions(catalogProperties, table.properties());
    Column[] columns;
    long datasetVersion;
    try (Dataset dataset = openDataset(location, storageOptions)) {
      datasetVersion = dataset.version();
      if (refreshMode == SchemaRefreshMode.VERSION_CHECK
          && !declaredOnly
          && !(forAlter && emptySchema)
          && !isDatasetVersionChanged(table, datasetVersion)) {
        return table;
      }
      columns = extractColumns(dataset.getSchema());
    } catch (UnsupportedTableStorageException e) {
      throw e;
    } catch (Exception e) {
      if (forAlter) {
        throw new IllegalStateException(
            ExceptionMessages.withCause(
                "Failed to load Lance schema before altering table " + ident, e),
            e);
      }
      LOG.debug(
          "Failed to load Lance schema from location {} for table {}. Return stored metadata.",
          location,
          ident,
          e);
      return table;
    }

    if (columns.length == 0) {
      // Dataset is genuinely empty: record the checked version so future DECLARED_AND_EMPTY loads
      // can skip the dataset open (see the early-return above). Declared tables are excluded
      // because their lance.declared flag is the authoritative "not yet written" signal.
      if (!declaredOnly) {
        return recordCheckedEmptyVersion(ident, datasetVersion);
      }
      return table;
    }

    return repairTableMetadata(ident, columns, datasetVersion);
  }

  private SchemaRefreshMode schemaRefreshMode() {
    return Optional.ofNullable(catalogProperties.get(LanceConstants.LANCE_SCHEMA_REFRESH_MODE))
        .map(mode -> mode.trim().replace('-', '_').toUpperCase())
        .map(SchemaRefreshMode::valueOf)
        .orElse(SchemaRefreshMode.DECLARED_AND_EMPTY);
  }

  private boolean isDeclaredOnly(Table table) {
    return isDeclaredOnly(table.properties());
  }

  private boolean isDeclaredOnly(Map<String, String> properties) {
    return Optional.ofNullable(properties.get(LanceConstants.LANCE_TABLE_DECLARED))
        .map(Boolean::parseBoolean)
        .orElse(false);
  }

  private boolean isDeclaredDistributedLocation(Table table) {
    return isDeclaredOnly(table)
        && isUnsupportedDistributedFileSystem(table.properties().get(Table.PROPERTY_LOCATION));
  }

  private boolean isDatasetVersionChanged(Table table, long datasetVersion) {
    return isDatasetVersionChanged(table.properties(), datasetVersion);
  }

  private boolean isDatasetVersionChanged(Map<String, String> properties, long datasetVersion) {
    String version = properties.get(LanceConstants.LANCE_TABLE_VERSION);
    if (StringUtils.isBlank(version)) {
      return true;
    }

    try {
      return Long.parseLong(version) != datasetVersion;
    } catch (NumberFormatException e) {
      return true;
    }
  }

  private Column[] extractColumns(Schema arrowSchema) {
    return arrowSchema.getFields().stream()
        .map(
            field ->
                Column.of(
                    field.getName(),
                    LanceDataTypeConverter.CONVERTER.toGravitino(field),
                    null,
                    field.isNullable(),
                    false,
                    DEFAULT_VALUE_NOT_SET))
        .toArray(Column[]::new);
  }

  private Table repairTableMetadata(NameIdentifier ident, Column[] columns, long datasetVersion) {
    try {
      TableEntity tableEntity =
          updateTableWithCasRetry(
              ident,
              current -> {
                if (!needsSchemaRefresh(current, datasetVersion)) {
                  return current;
                }
                return replaceColumnsFromDataset(current, columns, datasetVersion);
              });
      return toGenericTable(tableEntity);
    } catch (NoSuchEntityException e) {
      throw new NoSuchTableException(e, "Table %s does not exist", ident);
    } catch (EntityAlreadyExistsException e) {
      throw ExceptionMessages.illegalArgument("Failed to repair table " + ident, e);
    } catch (IOException e) {
      throw ExceptionMessages.wrap("Failed to repair table " + ident, e);
    }
  }

  /**
   * Repairs stored table metadata and retries only when another repair wins the same race.
   *
   * <p>Two concurrent loads can both read the old metadata. The first update wins; the second gets
   * {@link OptimisticLockException}. Repair is safe to run more than once, so the loser waits
   * briefly, reads the winner's latest row, and tries again. Lock wait timeouts are returned
   * immediately: each attempt has already consumed the backend's lock wait budget. Ordinary IO
   * failures are not safe to retry here and are returned immediately.
   */
  private TableEntity updateTableWithCasRetry(
      NameIdentifier ident, Function<TableEntity, TableEntity> updater) throws IOException {
    OptimisticLockException lastConflict = null;
    for (int attempt = 1; attempt <= REPAIR_UPDATE_MAX_ATTEMPTS; attempt++) {
      try {
        return store.update(ident, TableEntity.class, Entity.EntityType.TABLE, updater);
      } catch (OptimisticLockException e) {
        if (ExceptionUtils.isLockWaitTimeout(e)) {
          throw e;
        }
        lastConflict = e;
        LOG.debug(
            "Optimistic-lock conflict updating table {} metadata (attempt {}/{}), {}",
            ident,
            attempt,
            REPAIR_UPDATE_MAX_ATTEMPTS,
            attempt < REPAIR_UPDATE_MAX_ATTEMPTS ? "retrying" : "retries exhausted",
            e);

        if (attempt < REPAIR_UPDATE_MAX_ATTEMPTS) {
          backoffBeforeRetry(ident);
        }
      }
    }
    // Reaching here means every attempt lost to another writer. Keep the exception type so the
    // caller still knows this is an OCC conflict, and add the attempt count for diagnosis.
    throw new OptimisticLockException(
        lastConflict,
        "Failed to repair table %s after %d optimistic-lock attempts",
        ident,
        REPAIR_UPDATE_MAX_ATTEMPTS);
  }

  /**
   * Sleeps a short randomized backoff between two lost-CAS retries so that racing loads de-sync
   * instead of immediately colliding again. Package-private so tests can neutralize the sleep.
   *
   * @param ident the table being updated, used only for the interrupt error message
   * @throws IOException if the thread is interrupted while backing off
   */
  void backoffBeforeRetry(NameIdentifier ident) throws IOException {
    long backoffMillis =
        ThreadLocalRandom.current()
            .nextLong(REPAIR_RETRY_MIN_BACKOFF_MS, REPAIR_RETRY_MAX_BACKOFF_MS + 1);
    try {
      Thread.sleep(backoffMillis);
    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while retrying metadata update for " + ident, ie);
    }
  }

  private Table recordCheckedEmptyVersion(NameIdentifier ident, long datasetVersion) {
    try {
      TableEntity tableEntity =
          updateTableWithCasRetry(
              ident,
              current -> {
                if (!isDatasetVersionChanged(current.properties(), datasetVersion)) {
                  return current;
                }
                Map<String, String> updatedProperties = new HashMap<>(current.properties());
                updatedProperties.put(
                    LanceConstants.LANCE_TABLE_VERSION, String.valueOf(datasetVersion));
                // Always use an empty column list: the dataset is confirmed empty at this version.
                // Using current.columns() would preserve stale columns when the dataset schema was
                // cleared externally, causing future VERSION_CHECK loads to return stale metadata
                // permanently (the version sentinel would match but columns would be wrong).
                return TableEntity.builder()
                    .withId(current.id())
                    .withName(current.name())
                    .withNamespace(current.namespace())
                    .withComment(current.comment())
                    .withColumns(List.of())
                    .withProperties(updatedProperties)
                    .withPartitioning(current.partitioning())
                    .withDistribution(current.distribution())
                    .withSortOrders(current.sortOrders())
                    .withIndexes(current.indexes())
                    .withAuditInfo(
                        AuditInfo.builder()
                            .withCreator(current.auditInfo().creator())
                            .withCreateTime(current.auditInfo().createTime())
                            .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                            .withLastModifiedTime(Instant.now())
                            .build())
                    .build();
              });
      return toGenericTable(tableEntity);
    } catch (NoSuchEntityException e) {
      throw new NoSuchTableException(e, "Table %s does not exist", ident);
    } catch (EntityAlreadyExistsException e) {
      throw ExceptionMessages.illegalArgument(
          "Failed to record empty version for table " + ident, e);
    } catch (IOException e) {
      throw ExceptionMessages.wrap("Failed to record empty version for table " + ident, e);
    }
  }

  private boolean needsSchemaRefresh(TableEntity tableEntity, long datasetVersion) {
    return isDeclaredOnly(tableEntity.properties())
        || tableEntity.columns().isEmpty()
        || isDatasetVersionChanged(tableEntity.properties(), datasetVersion);
  }

  private TableEntity replaceColumnsFromDataset(
      TableEntity tableEntity, Column[] columns, long datasetVersion) {
    Map<String, String> updatedProperties = new HashMap<>(tableEntity.properties());
    updatedProperties.put(LanceConstants.LANCE_TABLE_VERSION, String.valueOf(datasetVersion));
    updatedProperties.remove(LanceConstants.LANCE_TABLE_DECLARED);

    AuditInfo columnAuditInfo =
        AuditInfo.builder()
            .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
            .withCreateTime(Instant.now())
            .build();
    // Tags, owners and privileges are attached to a column by id, so a column that is still in the
    // dataset keeps its id. It also keeps its comment and audit info, which the dataset doesn't
    // carry.
    Map<String, ColumnEntity> existingColumns =
        tableEntity.columns().stream()
            .collect(
                Collectors.toMap(
                    ColumnEntity::name, Function.identity(), (first, second) -> first));
    List<ColumnEntity> columnEntities =
        IntStream.range(0, columns.length)
            .mapToObj(
                i -> {
                  ColumnEntity existing = existingColumns.get(columns[i].name());
                  if (existing == null) {
                    return ColumnEntity.toColumnEntity(
                        columns[i], i, idGenerator.nextId(), columnAuditInfo);
                  }
                  return ColumnEntity.builder()
                      .withId(existing.id())
                      .withName(columns[i].name())
                      .withPosition(i)
                      .withDataType(columns[i].dataType())
                      .withComment(
                          columns[i].comment() != null ? columns[i].comment() : existing.comment())
                      .withNullable(columns[i].nullable())
                      .withAutoIncrement(columns[i].autoIncrement())
                      .withDefaultValue(columns[i].defaultValue())
                      .withAuditInfo((AuditInfo) existing.auditInfo())
                      .build();
                })
            .collect(Collectors.toList());

    return TableEntity.builder()
        .withId(tableEntity.id())
        .withName(tableEntity.name())
        .withNamespace(tableEntity.namespace())
        .withComment(tableEntity.comment())
        .withColumns(columnEntities)
        .withProperties(updatedProperties)
        .withPartitioning(tableEntity.partitioning())
        .withDistribution(tableEntity.distribution())
        .withSortOrders(tableEntity.sortOrders())
        .withIndexes(tableEntity.indexes())
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator(tableEntity.auditInfo().creator())
                .withCreateTime(tableEntity.auditInfo().createTime())
                .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                .withLastModifiedTime(Instant.now())
                .build())
        .build();
  }

  private GenericTable toGenericTable(TableEntity tableEntity) {
    return GenericTable.builder()
        .withName(tableEntity.name())
        .withComment(tableEntity.comment())
        .withColumns(
            tableEntity.columns().stream().map(this::toGenericColumn).toArray(Column[]::new))
        .withProperties(tableEntity.properties())
        .withAuditInfo(tableEntity.auditInfo())
        .withSortOrders(tableEntity.sortOrders())
        .withPartitioning(tableEntity.partitioning())
        .withDistribution(tableEntity.distribution())
        .withIndexes(tableEntity.indexes())
        .build();
  }

  private GenericColumn toGenericColumn(ColumnEntity columnEntity) {
    return GenericColumn.builder()
        .withName(columnEntity.name())
        .withComment(columnEntity.comment())
        .withAutoIncrement(columnEntity.autoIncrement())
        .withNullable(columnEntity.nullable())
        .withType(columnEntity.dataType())
        .withDefaultValue(columnEntity.defaultValue())
        .build();
  }

  /**
   * Handle the table changes on the underlying Lance dataset.
   *
   * <p>Note: this method can't guarantee the atomicity of the operations on Lance dataset. For
   * example, only a subset of changes may be applied if an exception occurs during the process.
   *
   * @param table the table to be altered
   * @param changes the changes to be applied
   * @return the new version id of the Lance dataset after applying the changes
   */
  long handleLanceTableChange(Table table, TableChange[] changes) {
    // Reject what Lance cannot apply before opening the dataset, so a change that fails these
    // checks does not leave the changes before it applied to the dataset but not to the metadata.
    validateLanceTableChanges(changes);
    String location = table.properties().get(Table.PROPERTY_LOCATION);
    Map<String, String> storageOptions =
        LancePropertiesUtils.resolveLanceStorageOptions(catalogProperties, table.properties());
    try (Dataset dataset = openDataset(location, storageOptions)) {
      List<TableChange> changesToApply =
          Arrays.stream(changes).anyMatch(change -> change instanceof TableChange.ColumnChange)
              ? validateLanceColumnNames(dataset, changes)
              : Arrays.asList(changes);
      for (TableChange change : changesToApply) {
        if (change instanceof TableChange.AddColumn addColumn) {
          String columnName = addColumn.fieldName()[0];

          Field field =
              LanceDataTypeConverter.CONVERTER.toArrowField(
                  columnName, addColumn.getDataType(), true);
          LanceDataTypeConverter.checkFileFormatVersion(field, dataset.getLanceFileFormatVersion());
          dataset.addColumns(List.of(field));
        } else if (change instanceof TableChange.DeleteColumn deleteColumn) {
          dataset.dropColumns(List.of(deleteColumn.fieldName()[0]));
        } else if (change instanceof TableChange.AddIndex addIndex) {
          IndexType indexType = IndexType.valueOf(addIndex.getType().name());
          IndexParams indexParams = getIndexParamsByIndexType(indexType);
          dataset.createIndex(
              IndexOptions.builder(
                      Arrays.stream(addIndex.getFieldNames())
                          .map(field -> String.join(".", field))
                          .collect(Collectors.toList()),
                      indexType,
                      indexParams)
                  .replace(true)
                  .withIndexName(addIndex.getName())
                  .build());
        } else if (change instanceof TableChange.RenameColumn renameColumn) {
          ColumnAlteration lanceColumnAlter =
              new ColumnAlteration.Builder(renameColumn.fieldName()[0])
                  .rename(renameColumn.getNewName())
                  .build();
          dataset.alterColumns(List.of(lanceColumnAlter));
        }
      }
      return dataset.getVersion().getId();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw ExceptionMessages.wrap(
          "Failed to handle alterations to Lance dataset at location " + location, e);
    }
  }

  private static List<TableChange> validateLanceColumnNames(
      Dataset dataset, TableChange[] changes) {
    // Use the dataset schema, including out-of-band changes, and validate the whole ordered
    // request before applying any changes. A late name conflict must not leave earlier edits.
    Set<String> columnNames =
        dataset.getSchema().getFields().stream().map(Field::getName).collect(Collectors.toSet());
    List<TableChange> changesToApply = new ArrayList<>(changes.length);
    for (TableChange change : changes) {
      if (change instanceof TableChange.AddColumn addColumn) {
        String name = addColumn.fieldName()[0];
        Preconditions.checkArgument(columnNames.add(name), "Column already exists: %s", name);
      } else if (change instanceof TableChange.DeleteColumn deleteColumn) {
        String name = deleteColumn.fieldName()[0];
        boolean exists = columnNames.remove(name);
        Preconditions.checkArgument(
            exists || Boolean.TRUE.equals(deleteColumn.getIfExists()),
            "Column does not exist: %s",
            name);
        if (!exists) {
          // Honor ifExists before reaching Lance, whose dropColumns rejects missing fields.
          continue;
        }
      } else if (change instanceof TableChange.RenameColumn renameColumn) {
        String oldName = renameColumn.fieldName()[0];
        String newName = renameColumn.getNewName();
        Preconditions.checkArgument(
            columnNames.remove(oldName), "Column does not exist: %s", oldName);
        Preconditions.checkArgument(columnNames.add(newName), "Column already exists: %s", newName);
      }
      changesToApply.add(change);
    }
    return changesToApply;
  }

  private static void validateLanceTableChanges(TableChange[] changes) {
    for (TableChange change : changes) {
      if (change instanceof TableChange.AddColumn addColumn) {
        String[] fieldName = addColumn.fieldName();
        Preconditions.checkArgument(
            fieldName.length == 1,
            "Lance only supports adding top-level columns: %s",
            String.join(".", fieldName));
        String columnName = fieldName[0];
        Preconditions.checkArgument(
            addColumn.isNullable(),
            "Lance only supports adding nullable columns because existing rows are backfilled "
                + "with null: %s",
            columnName);
        Preconditions.checkArgument(
            TableChange.ColumnPosition.defaultPos().equals(addColumn.getPosition()),
            "Lance only supports appending new columns: %s",
            columnName);
        Preconditions.checkArgument(
            !addColumn.isAutoIncrement(),
            "Lance does not support adding auto-increment columns: %s",
            columnName);
        Preconditions.checkArgument(
            addColumn.getDefaultValue() == null
                || addColumn.getDefaultValue().equals(DEFAULT_VALUE_NOT_SET),
            "Lance does not support default values when adding columns: %s",
            columnName);
      } else if (change instanceof TableChange.DeleteColumn
          || change instanceof TableChange.RenameColumn) {
        String[] fieldName = ((TableChange.ColumnChange) change).fieldName();
        // Gravitino stores a Lance table's columns as top-level columns only, so a nested change
        // applied to the dataset could not be recorded in the metadata.
        Preconditions.checkArgument(
            fieldName.length == 1,
            "Lance only supports dropping or renaming top-level columns: %s",
            String.join(".", fieldName));
      } else if (!(change instanceof TableChange.AddIndex)) {
        // Currently, only column add/drop/rename and index addition are supported.
        // TODO: Support change column type once we have a clear knowledge about the means of
        // castTo in Lance.
        throw new UnsupportedOperationException(
            "Unsupported changes to lance table: " + change.getClass().getSimpleName());
      }
    }
  }

  Dataset openDataset(String location) {
    return openDataset(location, Map.of());
  }

  Dataset openDataset(String location, Map<String, String> storageOptions) {
    rejectUnsupportedDistributedFileSystem(location);
    // Do not pass an explicit allocator: OpenDatasetBuilder then sets selfManagedAllocator=true
    // so Dataset.close() will release the off-heap memory. Passing new RootAllocator() sets
    // selfManagedAllocator=false and leaks the allocator on every call.
    // Hold the read lock across session lookup and Dataset.open() so close() cannot free the
    // native session handle before Dataset.open() retains its own reference.
    sessionLock.readLock().lock();
    try {
      return Dataset.open()
          .uri(location)
          .readOptions(
              new ReadOptions.Builder()
                  .setSession(getOrCreateSession())
                  .setStorageOptions(storageOptions)
                  .build())
          .build();
    } finally {
      sessionLock.readLock().unlock();
    }
  }

  /**
   * Returns whether this table operations instance has been closed.
   *
   * @return true if closed, false otherwise
   */
  @VisibleForTesting
  public boolean isClosed() {
    return isClosed;
  }

  /**
   * Returns the catalog-scoped Lance session, instantiating it lazily if not already present.
   *
   * @return the shared {@link Session} instance
   * @throws IllegalStateException if this table operations instance has been closed
   */
  @VisibleForTesting
  public Session session() {
    sessionLock.readLock().lock();
    try {
      return getOrCreateSession();
    } finally {
      sessionLock.readLock().unlock();
    }
  }

  @VisibleForTesting
  Session getLanceSession() {
    return lanceSession;
  }

  private IndexParams getIndexParamsByIndexType(IndexType indexType) {
    switch (indexType) {
      case SCALAR:
        return IndexParams.builder().build();
      case VECTOR:
        // TODO make these parameters configurable
        int numberOfDimensions = 3; // this value should be determined dynamically based on the data
        // Add properties to Index to set this value.
        return IndexParams.builder()
            .setVectorIndexParams(
                VectorIndexParams.ivfPq(2, 8, numberOfDimensions, DistanceType.L2, 2))
            .build();
      default:
        throw new IllegalArgumentException("Unsupported index type: " + indexType);
    }
  }

  private void dropExternalTableForRegistration(NameIdentifier ident) {
    try {
      Table existing = super.loadTable(ident);
      validateLanceTable(ident, existing);
      Preconditions.checkArgument(
          LancePropertiesUtils.isExternalTable(existing.properties()),
          "Cannot overwrite managed Lance table %s with a registration; "
              + "explicitly drop or purge the managed table before registering a replacement",
          ident);
      // Registration replaces external metadata only. Calling dropTable could delete a managed
      // dataset, including the same dataset that the incoming registration just validated.
      super.dropTable(ident);
    } catch (NoSuchTableException e) {
      // No existing registration needs replacing.
    }
  }

  /**
   * Validates that a caller-supplied location resolves to an existing, valid Lance dataset before
   * metadata changes adopt it. An explicit purge can later delete the registered location, so a
   * plain directory must not be adopted as if it were a Lance dataset (issue #13696).
   *
   * <p>This checks dataset existence, not operator-defined storage scope or purge authorization.
   *
   * @param ident the table being registered, used only for the error message
   * @param location the caller-supplied dataset location
   * @param properties the table properties, used to resolve storage options
   * @throws UnsupportedTableStorageException if the location scheme is hdfs or viewfs
   * @throws IllegalArgumentException if the SDK rejects the dataset location as invalid input
   * @throws RuntimeException if storage access or closing the validation dataset fails
   */
  private void validateExistingDatasetLocation(
      NameIdentifier ident, String location, Map<String, String> properties) {
    Map<String, String> storageOptions =
        LancePropertiesUtils.resolveLanceStorageOptions(catalogProperties, properties);
    String context =
        String.format(
            "Could not validate location %s for Lance table %s as a readable Lance dataset",
            location, ident);
    Dataset dataset;
    try {
      dataset = openDataset(location, storageOptions);
    } catch (UnsupportedTableStorageException e) {
      throw e;
    } catch (IllegalArgumentException e) {
      // Lance maps DatasetNotFound and InvalidInput to IllegalArgumentException, while storage
      // I/O errors use IOException. Preserve that distinction for the REST error mapper.
      throw ExceptionMessages.illegalArgument(context + "; check dataset existence and format", e);
    } catch (Exception e) {
      throw ExceptionMessages.wrap(
          context + "; check access permissions and storage connectivity", e);
    }

    try (Dataset ignored = dataset) {
      LOG.debug("Validated Lance dataset at location {} for table {}", location, ident);
    } catch (Exception e) {
      // Cleanup failures are server errors, even if close throws IllegalArgumentException.
      throw ExceptionMessages.wrap("Failed to close validated dataset for table " + ident, e);
    }
  }

  /**
   * Rejects server-side dataset I/O for Hadoop distributed file systems.
   *
   * <p>lance-core opens storage through its own object store. It does not call Hadoop FileSystem on
   * the calling thread, so wrapping {@code Dataset} in {@code UserGroupInformation.doAs} cannot
   * select an HDFS user. {@code hdfs} and {@code viewfs} locations can still be stored as metadata.
   *
   * @param location the table location for this operation
   * @throws UnsupportedOperationException if the location scheme is hdfs or viewfs
   */
  private static void rejectUnsupportedDistributedFileSystem(String location) {
    String scheme = storageScheme(location);
    if ("hdfs".equals(scheme) || "viewfs".equals(scheme)) {
      throw new UnsupportedTableStorageException(
          "Lance server-side I/O does not support "
              + scheme
              + " locations. The path can be stored as table metadata, but creating, opening,"
              + " registering, or deleting the Lance dataset is not supported: "
              + location);
    }
  }

  private static boolean isUnsupportedDistributedFileSystem(String location) {
    String scheme = storageScheme(location);
    return "hdfs".equals(scheme) || "viewfs".equals(scheme);
  }

  private static String storageScheme(String location) {
    if (StringUtils.isBlank(location)) {
      return null;
    }
    String trimmed = location.trim();
    try {
      String scheme = new URI(trimmed).getScheme();
      if (scheme != null) {
        return scheme.toLowerCase(Locale.ROOT);
      }
    } catch (URISyntaxException ignored) {
      // A path with a space is not a legal URI, but hdfs://nn/my table and
      // hdfs:/warehouse/sales reports are still HDFS locations.
      String scheme = schemeBeforeColon(trimmed);
      if (scheme != null) {
        return scheme;
      }
    }
    return null;
  }

  private static String schemeBeforeColon(String location) {
    int colon = location.indexOf(':');
    if (colon <= 0) {
      return null;
    }
    String scheme = location.substring(0, colon);
    if (!Character.isLetter(scheme.charAt(0))) {
      return null;
    }
    for (int i = 1; i < scheme.length(); i++) {
      char c = scheme.charAt(i);
      if (!Character.isLetterOrDigit(c) && c != '+' && c != '-' && c != '.') {
        return null;
      }
    }
    return scheme.toLowerCase(Locale.ROOT);
  }

  private Session getOrCreateSession() {
    if (isClosed) {
      throw new IllegalStateException("LanceTableOperations is closed");
    }
    if (lanceSession == null) {
      synchronized (sessionInitLock) {
        if (isClosed) {
          throw new IllegalStateException("LanceTableOperations is closed");
        }
        if (lanceSession == null) {
          lanceSession = createSession();
        }
      }
    }
    return lanceSession;
  }

  private Session createSession() {
    long metadataCacheSizeBytes =
        parseCacheSizeBytes(
            LanceConstants.LANCE_SESSION_METADATA_CACHE_SIZE_BYTES,
            Session.DEFAULT_METADATA_CACHE_SIZE_BYTES);
    long indexCacheSizeBytes =
        parseCacheSizeBytes(
            LanceConstants.LANCE_SESSION_INDEX_CACHE_SIZE_BYTES,
            GenericCatalogPropertiesMetadata.DEFAULT_LANCE_SESSION_INDEX_CACHE_SIZE_BYTES);

    LOG.info(
        "Initializing Lance session cache with metadataCacheSizeBytes={}, indexCacheSizeBytes={}",
        metadataCacheSizeBytes,
        indexCacheSizeBytes);
    return Session.builder()
        .metadataCacheSizeBytes(metadataCacheSizeBytes)
        .indexCacheSizeBytes(indexCacheSizeBytes)
        .build();
  }

  private long parseCacheSizeBytes(String propertyKey, long defaultValue) {
    String propValue = catalogProperties.get(propertyKey);
    if (StringUtils.isBlank(propValue)) {
      return defaultValue;
    }
    return GenericCatalogPropertiesMetadata.parseNonNegativeLong(propertyKey, propValue);
  }
}
