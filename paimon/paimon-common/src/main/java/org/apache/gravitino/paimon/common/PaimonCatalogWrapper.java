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
package org.apache.gravitino.paimon.common;

import com.google.common.util.concurrent.Striped;
import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.paimon.common.PaimonCatalogException.Resource;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.AbstractCatalog;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Database;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.PropertyChange;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableSnapshot;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.FileSystemBranchManager;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;
import org.apache.paimon.utils.TimeUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wraps a Paimon {@link Catalog} (filesystem, JDBC or Hive backend) and adapts it to the Paimon
 * REST catalog protocol.
 *
 * <p>The wrapped catalog persists table metadata. The initial main UUID of a REST-created table is
 * stored in {@link #TABLE_UUID_OPTION}. A fast-forward replaces the target writer identity in a
 * file under the target branch directory before replacing its schema history. Data file IO and
 * snapshot files live on the table location under the warehouse. Snapshot writes run under the
 * backend's table lock and return {@code false} when the snapshot already exists so the client can
 * regenerate and retry. Tables created outside REST persist their identity in a file under the
 * table location, so deleting and recreating the table also replaces its identity.
 */
public class PaimonCatalogWrapper implements Closeable {

  /** Table option that stores the configured table uuid. */
  public static final String TABLE_UUID_OPTION = "rest.uuid";

  private static final Logger LOG = LoggerFactory.getLogger(PaimonCatalogWrapper.class);

  private static final Striped<java.util.concurrent.locks.Lock> LOCAL_TABLE_LOCKS =
      Striped.lazyWeakLock(1024);

  // Coordinate all wrappers and branches in this process without re-entering catalog DDL locks.
  // A database drop must exclude table mutations across all wrappers until the native
  // non-cascading check and delete are both complete.
  private static final Striped<ReadWriteLock> DATABASE_LIFECYCLE =
      Striped.lazyWeakReadWriteLock(256);
  private static final Striped<ReadWriteLock> TABLE_LIFECYCLE = Striped.lazyWeakReadWriteLock(1024);

  private static final String PATH_OPTION = "path";
  private static final String TABLE_UUID_FILE = ".rest-uuid";
  private static final String WRITER_SUFFIX_OPTION = "rest.writer-suffix";

  private static final String EARLIEST_SNAPSHOT = "EARLIEST";
  private static final String LATEST_SNAPSHOT = "LATEST";

  private final Catalog catalog;
  private final Options catalogOptions;
  private final String catalogName;

  /**
   * Creates a wrapper over a new Paimon catalog built from the given options.
   *
   * @param catalogName the configured name of this catalog
   * @param catalogOptions the catalog configuration (metastore, warehouse, uri, credentials...)
   */
  public PaimonCatalogWrapper(String catalogName, Options catalogOptions) {
    this.catalogName = catalogName;
    this.catalogOptions = PaimonCatalogOptions.fromProperties(catalogOptions.toMap());
    this.catalog = CatalogFactory.createCatalog(CatalogContext.create(this.catalogOptions));
    LOG.info(
        "Created Paimon catalog '{}' with metastore {}",
        catalogName,
        this.catalogOptions.get(CatalogOptions.METASTORE));
  }

  PaimonCatalogWrapper(String catalogName, Options catalogOptions, Catalog catalog) {
    this.catalogName = catalogName;
    this.catalogOptions = catalogOptions;
    this.catalog = catalog;
  }

  /**
   * Returns the configured catalog name.
   *
   * @return the catalog name
   */
  public String name() {
    return catalogName;
  }

  /**
   * Returns the raw catalog options used to build the client-facing config response.
   *
   * @return the catalog options
   */
  public Options catalogOptions() {
    return catalogOptions;
  }

  // ------------------------------------------------------------------
  // Database operations
  // ------------------------------------------------------------------

  /**
   * Lists all database names in ascending order.
   *
   * @return the sorted database names
   */
  public List<String> listDatabases() {
    return catalog.listDatabases().stream().sorted().collect(Collectors.toList());
  }

  /**
   * Creates a database.
   *
   * @param name the database name
   * @param options the database options
   */
  public void createDatabase(String name, @Nullable Map<String, String> options) {
    try {
      catalog.createDatabase(name, false, options == null ? Collections.emptyMap() : options);
    } catch (Catalog.DatabaseAlreadyExistException e) {
      throw PaimonCatalogException.alreadyExists(
          Resource.DATABASE, name, "Database %s already exists.", name);
    }
  }

  /**
   * Loads a database.
   *
   * @param name the database name
   * @return the database metadata
   */
  public Database getDatabase(String name) {
    try {
      // Other principals and the Gravitino connector have their own catalog instances.
      // Bypass only the database cache, which has no explicit invalidation API.
      Catalog backend =
          catalog instanceof CachingCatalog ? ((CachingCatalog) catalog).wrapped() : catalog;
      return backend.getDatabase(name);
    } catch (Catalog.DatabaseNotExistException e) {
      throw databaseNotExist(name);
    }
  }

  /**
   * Drops a database. The database must be empty.
   *
   * @param name the database name
   */
  public void dropDatabase(String name) {
    java.util.concurrent.locks.Lock lock = DATABASE_LIFECYCLE.get(name).writeLock();
    lock.lock();
    try {
      if (backend() instanceof FileSystemCatalog
          && !CatalogUtils.isSystemDatabase(name)
          && !listTables(name).isEmpty()) {
        throw new Catalog.DatabaseNotEmptyException(name);
      }
      catalog.dropDatabase(name, false /* ignoreIfNotExists */, false /* cascade */);
    } catch (Catalog.DatabaseNotExistException e) {
      throw databaseNotExist(name);
    } catch (Catalog.DatabaseNotEmptyException e) {
      throw PaimonCatalogException.invalid(
          "Database %s is not empty. It must be empty before it is dropped.", name);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Alters database properties by removing and updating options.
   *
   * @param name the database name
   * @param removals the option keys to remove
   * @param updates the option keys to set
   * @return the removed keys, updated keys and keys that were missing
   */
  public AlterDatabaseResult alterDatabase(
      String name, @Nullable List<String> removals, @Nullable Map<String, String> updates) {
    try {
      Database database = getDatabase(name);
      Map<String, String> current = database.options();
      List<String> removed =
          removals == null
              ? Collections.emptyList()
              : removals.stream().filter(current::containsKey).collect(Collectors.toList());
      List<String> missing =
          removals == null
              ? Collections.emptyList()
              : removals.stream()
                  .filter(key -> !current.containsKey(key))
                  .collect(Collectors.toList());
      List<PropertyChange> changes = new ArrayList<>();
      if (removals != null) {
        removals.forEach(key -> changes.add(PropertyChange.removeProperty(key)));
      }
      if (updates != null) {
        updates.forEach((key, value) -> changes.add(PropertyChange.setProperty(key, value)));
      }
      catalog.alterDatabase(name, changes, false);
      List<String> updated =
          updates == null
              ? Collections.emptyList()
              : updates.keySet().stream().sorted().collect(Collectors.toList());
      return new AlterDatabaseResult(removed, updated, missing);
    } catch (Catalog.DatabaseNotExistException e) {
      throw databaseNotExist(name);
    }
  }

  // ------------------------------------------------------------------
  // Table operations
  // ------------------------------------------------------------------

  /**
   * Lists all table names of a database in ascending order.
   *
   * @param database the database name
   * @return the sorted table names
   */
  public List<String> listTables(String database) {
    try {
      List<String> tables = catalog.listTables(database);
      Catalog nativeCatalog = backend();
      if (nativeCatalog instanceof FileSystemCatalog
          && !CatalogUtils.isSystemDatabase(database)
          && recoverMissingTables((FileSystemCatalog) nativeCatalog, database, tables)) {
        tables = catalog.listTables(database);
      }
      return tables.stream().sorted().collect(Collectors.toList());
    } catch (Catalog.DatabaseNotExistException e) {
      throw databaseNotExist(database);
    } catch (IOException e) {
      throw PaimonCatalogException.failure(
          e, "Cannot check pending table recovery in %s", database);
    }
  }

  /**
   * Lists tables matching an optional Paimon table type.
   *
   * @param databaseName the database name
   * @param tableType the type to match, or null or empty for all types
   * @return the matching table names
   */
  public List<String> listTables(String databaseName, @Nullable String tableType) {
    return listTables(databaseName, tableType, name -> true);
  }

  /**
   * Lists tables matching a name predicate before fetching table metadata for {@code tableType}.
   *
   * @param databaseName the database name
   * @param tableType the type to match, or null or empty for all types
   * @param nameFilter predicate applied to table names before any table metadata lookup
   * @return the matching table names
   */
  public List<String> listTables(
      String databaseName, @Nullable String tableType, Predicate<String> nameFilter) {
    List<String> tables =
        listTables(databaseName).stream().filter(nameFilter).collect(Collectors.toList());
    if (tableType == null || tableType.isEmpty()) {
      return tables;
    }
    List<String> matching = new ArrayList<>();
    for (String name : tables) {
      Identifier identifier = Identifier.create(databaseName, name);
      try (TableRead ignored = new TableRead(identifier)) {
        recoverFastForward(identifier);
        if (tableType.equals(loadFreshTable(identifier).options().getOrDefault("type", "table"))) {
          matching.add(name);
        }
      } catch (Catalog.TableNotExistException e) {
        // A table can disappear after listing its name. Keep the remaining matches.
      }
    }
    return matching;
  }

  /**
   * Creates a table. The table uuid is generated and persisted as a table option. External tables
   * (custom path) are not supported yet.
   *
   * @param identifier the table identifier
   * @param schema the table schema
   */
  public void createTable(Identifier identifier, Schema schema) {
    if (schema.options().containsKey(PATH_OPTION)) {
      throw PaimonCatalogException.unsupported(
          "External tables (custom path) are not supported by the Paimon REST server yet.");
    }
    Map<String, String> options = new HashMap<>(schema.options());
    // A branch-qualified load sets the reader's branch. A new table always starts on main.
    options.remove(CoreOptions.BRANCH.key());
    restoreDataFilePrefix(options);
    options.keySet().forEach(PaimonCatalogWrapper::validateMutableProperty);
    options.put(TABLE_UUID_OPTION, UUID.randomUUID().toString());
    Schema withUuid =
        new Schema(
            schema.fields(),
            schema.partitionKeys(),
            schema.primaryKeys(),
            options,
            schema.comment());
    try (TableMutation ignored = new TableMutation(identifier)) {
      recoverFastForward(identifier);
      catalog.createTable(identifier, withUuid, false);
    } catch (Catalog.DatabaseNotExistException e) {
      throw databaseNotExist(identifier.getDatabaseName());
    } catch (Catalog.TableAlreadyExistException e) {
      throw PaimonCatalogException.alreadyExists(
          Resource.TABLE,
          identifier.getObjectName(),
          "Table %s already exists.",
          identifier.getFullName());
    }
  }

  /**
   * Loads a table and its persistent identity. Each non-main branch stores an independent identity
   * in its own directory so that recreating the branch invalidates outstanding writers.
   *
   * @param identifier the table identifier
   * @return the table and its identity
   */
  public LoadedTable getTable(Identifier identifier) {
    try (TableRead ignored = new TableRead(identifier)) {
      FileStoreTable table = getFileTable(identifier);
      String uuid = loadTableUuid(identifier, table);
      if (uuid != null) {
        return new LoadedTable(table, uuid);
      }
      Identifier lockKey = isMain(identifier) ? baseTable(identifier) : identifier;
      return withSnapshotLock(
          lockKey,
          table,
          () -> {
            FileStoreTable current = getFileTable(identifier);
            String existing = loadTableUuid(identifier, current);
            if (existing == null) {
              Path uuidPath = identityPath(identifier, current);
              FileIO io = current.fileIO();
              if (io.exists(uuidPath) || io.exists(stagedIdentity(uuidPath))) {
                // Repair an empty identity under the snapshot lock. Never revive rest.uuid.
                rotateTableUuid(io, uuidPath);
              } else {
                io.tryToWriteAtomic(uuidPath, UUID.randomUUID().toString());
              }
              existing = io.readFileUtf8(uuidPath);
            }
            return new LoadedTable(current, existing);
          });
    } catch (PaimonCatalogException e) {
      throw e;
    } catch (Exception e) {
      throw PaimonCatalogException.failure(
          e,
          "Failed to initialize identity of table %s: %s",
          identifier.getFullName(),
          errorMessage(e));
    }
  }

  /**
   * Alters a table schema.
   *
   * @param identifier the table identifier
   * @param changes the schema changes
   */
  public void alterTable(Identifier identifier, List<SchemaChange> changes) {
    for (SchemaChange change : changes) {
      if (change instanceof SchemaChange.SetOption) {
        validateMutableProperty(((SchemaChange.SetOption) change).key());
      } else if (change instanceof SchemaChange.RemoveOption) {
        validateMutableProperty(((SchemaChange.RemoveOption) change).key());
      }
    }
    try (TableMutation ignored = new TableMutation(identifier)) {
      recoverFastForward(identifier);
      catalog.alterTable(identifier, changes, false);
    } catch (Catalog.TableNotExistException e) {
      throw tableNotExist(identifier);
    } catch (Catalog.ColumnNotExistException e) {
      throw PaimonCatalogException.notFound(
          Resource.COLUMN,
          e.column(),
          "Column %s does not exist in table %s.",
          e.column(),
          identifier.getFullName());
    } catch (Catalog.ColumnAlreadyExistException e) {
      throw PaimonCatalogException.alreadyExists(
          Resource.COLUMN,
          e.column(),
          "Column %s already exists in table %s.",
          e.column(),
          identifier.getFullName());
    }
  }

  /**
   * Drops a table together with its data (Paimon semantics; drop equals purge).
   *
   * @param identifier the table identifier
   */
  public void dropTable(Identifier identifier) {
    try (TableMutation ignored = new TableMutation(identifier)) {
      recoverFastForward(identifier);
      catalog.dropTable(identifier, false);
    } catch (Catalog.TableNotExistException e) {
      throw tableNotExist(identifier);
    }
  }

  /**
   * Renames a table.
   *
   * @param source the source identifier
   * @param destination the destination identifier
   */
  public void renameTable(Identifier source, Identifier destination) {
    try (TableMutation ignored = new TableMutation(source, destination)) {
      recoverFastForward(source);
      recoverFastForward(destination);
      catalog.renameTable(source, destination, false);
    } catch (Catalog.TableNotExistException e) {
      throw tableNotExist(source);
    } catch (Catalog.TableAlreadyExistException e) {
      throw PaimonCatalogException.alreadyExists(
          Resource.TABLE,
          destination.getObjectName(),
          "Table %s already exists.",
          destination.getFullName());
    }
  }

  // ------------------------------------------------------------------
  // Snapshots and commits
  // ------------------------------------------------------------------

  /**
   * Commits a snapshot produced by a client writer. The commit is an atomic create-if-not-exists of
   * the snapshot file at the table location. A conflicting snapshot returns {@code false} so the
   * writer can regenerate and retry.
   *
   * @param identifier the table identifier, possibly branch-qualified
   * @param tableId the uuid of the table as known by the client
   * @param baseSnapshotUuid the snapshot UUID used by the writer, or null for legacy writers
   * @param snapshot the snapshot to commit
   * @return true when the snapshot was committed
   */
  public boolean commitTable(
      Identifier identifier,
      @Nullable String tableId,
      @Nullable String baseSnapshotUuid,
      Snapshot snapshot) {
    FileStoreTable table = getFileTable(identifier);
    try {
      return withTableLock(
          identifier,
          table,
          () -> {
            // Reload inside the lock: a table may have been dropped and recreated by another
            // catalog since the request arrived. Never commit using cached metadata or identity.
            FileStoreTable current = getFileTable(identifier);
            if (tableId == null || !tableId.equals(loadTableUuid(identifier, current))) {
              // Paimon 2.1 switchToBranch copies the source UUID. Accepting a main UUID here
              // would also authorize a pending write from a dropped and recreated branch.
              if (tableId != null
                  && !isMain(identifier)
                  && tableId.equals(loadTableUuid(baseTable(identifier), current))) {
                throw PaimonCatalogException.invalid(
                    "Reload %s by its branch-qualified identifier before writing. "
                        + "switchToBranch retains the main table ID.",
                    identifier.getFullName());
              }
              throw PaimonCatalogException.notFound(
                  Resource.TABLE,
                  identifier.getObjectName(),
                  "The writer identity for %s is missing or stale. Reload the target before writing.",
                  identifier.getFullName());
            }
            SnapshotManager manager = current.snapshotManager();
            Snapshot latest = manager.latestSnapshot();
            long nextId = latest == null ? Snapshot.FIRST_SNAPSHOT_ID : latest.id() + 1;
            if (snapshot.id() != nextId
                || !current.schemaManager().schemaExists(snapshot.schemaId())
                || (baseSnapshotUuid != null
                    && (latest == null || !baseSnapshotUuid.equals(latest.uuid())))) {
              return false;
            }
            validateDataFiles(current, tableId, latest, snapshot);
            Path snapshotPath = manager.snapshotPath(snapshot.id());
            FileIO fileIO = current.fileIO();
            // Object-store rename is not necessarily atomic. The existence check and snapshot
            // creation must stay in the same backend lock, as in Paimon's RenamingSnapshotCommit.
            if (fileIO.exists(snapshotPath)
                || !fileIO.tryToWriteAtomic(snapshotPath, snapshot.toJson())) {
              return false;
            }
            try {
              manager.commitLatestHint(snapshot.id());
            } catch (IOException e) {
              // The snapshot file is already durable and visible; the LATEST hint is advisory.
              LOG.warn(
                  "Snapshot {} committed to table {}, but failed to update LATEST hint",
                  snapshot.id(),
                  identifier.getFullName(),
                  e);
            }
            return true;
          });
    } catch (PaimonCatalogException e) {
      throw e;
    } catch (Exception e) {
      throw PaimonCatalogException.failure(
          e,
          "Failed to commit snapshot %s to table %s: %s",
          snapshot.id(),
          identifier.getFullName(),
          errorMessage(e));
    }
  }

  /**
   * Loads the latest snapshot of a table.
   *
   * @param identifier the table identifier
   * @return the latest snapshot, or empty when the table has no snapshot yet
   */
  public Optional<Snapshot> loadLatestSnapshot(Identifier identifier) {
    try (TableRead ignored = new TableRead(identifier)) {
      FileStoreTable table = getFileTable(identifier);
      return Optional.ofNullable(table.snapshotManager().latestSnapshot());
    }
  }

  /**
   * Loads the latest snapshot together with statistics of its live data files.
   *
   * @param identifier the native table identifier, possibly branch-qualified
   * @return snapshot statistics, or empty if the table has no snapshot
   */
  public Optional<TableSnapshot> loadLatestTableSnapshot(Identifier identifier) {
    try (TableRead ignored = new TableRead(identifier)) {
      FileStoreTable table = getFileTable(identifier);
      Snapshot snapshot = table.snapshotManager().latestSnapshot();
      if (snapshot == null) {
        return Optional.empty();
      }
      List<ManifestEntry> files = table.store().newScan().withSnapshot(snapshot).plan().files();
      long size = 0;
      long creationTime = 0;
      for (ManifestEntry entry : files) {
        size += entry.file().fileSize();
        creationTime = Math.max(creationTime, entry.file().creationTimeEpochMillis());
      }
      return Optional.of(
          new TableSnapshot(
              snapshot, snapshot.totalRecordCount(), size, files.size(), creationTime));
    }
  }

  /**
   * Loads a snapshot of a table by version: {@code EARLIEST}, {@code LATEST} or a numeric snapshot
   * id or tag name.
   *
   * @param identifier the table identifier
   * @param version the version specifier
   * @return the snapshot
   */
  public Snapshot loadSnapshot(Identifier identifier, String version) {
    try (TableRead ignored = new TableRead(identifier)) {
      FileStoreTable table = getFileTable(identifier);
      SnapshotManager snapshotManager = table.snapshotManager();
      Snapshot snapshot;
      if (EARLIEST_SNAPSHOT.equalsIgnoreCase(version)) {
        snapshot = snapshotManager.earliestSnapshot();
      } else if (LATEST_SNAPSHOT.equalsIgnoreCase(version)) {
        snapshot = snapshotManager.latestSnapshot();
      } else {
        try {
          snapshot = snapshotManager.tryGetSnapshot(Long.parseLong(version));
        } catch (NumberFormatException | FileNotFoundException e) {
          snapshot = null;
        }
        if (snapshot == null) {
          snapshot = table.tagManager().get(version).map(Tag::trimToSnapshot).orElse(null);
        }
      }
      if (snapshot == null) {
        throw snapshotNotExist(identifier, version);
      }
      return snapshot;
    }
  }

  /**
   * Lists all snapshots of a table in ascending snapshot id order.
   *
   * @param identifier the table identifier
   * @return the snapshots
   */
  public List<Snapshot> listSnapshots(Identifier identifier) {
    try (TableRead ignored = new TableRead(identifier)) {
      FileStoreTable table = getFileTable(identifier);
      try {
        List<Snapshot> snapshots = new ArrayList<>();
        table.snapshotManager().snapshots().forEachRemaining(snapshots::add);
        snapshots.sort(Comparator.comparingLong(Snapshot::id));
        return snapshots;
      } catch (IOException e) {
        throw PaimonCatalogException.failure(
            e,
            "Failed to list snapshots of table %s: %s",
            identifier.getFullName(),
            errorMessage(e));
      }
    }
  }

  // ------------------------------------------------------------------
  // Branches, tags, rollback and table registration
  // ------------------------------------------------------------------

  /**
   * Lists all branch names of a table.
   *
   * @param identifier the table identifier
   * @return the branch names
   */
  public List<String> listBranches(Identifier identifier) {
    try (TableRead ignored = new TableRead(identifier)) {
      return branchManager(identifier).branches();
    }
  }

  /**
   * Creates a branch, optionally from an existing tag.
   *
   * @param identifier the table identifier
   * @param branch the new branch name
   * @param fromTag the tag to create the branch from, may be null for the latest snapshot
   */
  public void createBranch(Identifier identifier, String branch, @Nullable String fromTag) {
    try (TableMutation ignored = new TableMutation(identifier)) {
      createBranch(getFileTable(identifier), branch, fromTag);
    } catch (PaimonCatalogException e) {
      throw e;
    } catch (Exception e) {
      if (fromTag != null && isNotExistMessage(e) && messageContains(e, "tag")) {
        throw mapBranchTagException(e, Resource.TAG, fromTag);
      }
      throw mapBranchTagException(e, Resource.BRANCH, branch);
    }
  }

  /**
   * Drops a branch.
   *
   * @param identifier the table identifier
   * @param branch the branch name
   */
  public void dropBranch(Identifier identifier, String branch) {
    try (TableMutation ignored = new TableMutation(identifier)) {
      dropBranch(branchManager(identifier), branch);
    } catch (PaimonCatalogException e) {
      throw e;
    } catch (Exception e) {
      throw mapBranchTagException(e, Resource.BRANCH, branch);
    }
  }

  /**
   * Renames a branch.
   *
   * @param identifier the table identifier
   * @param branch the current branch name
   * @param toBranch the new branch name
   */
  public void renameBranch(Identifier identifier, String branch, String toBranch) {
    try (TableMutation ignored = new TableMutation(identifier)) {
      BranchManager branches = branchManager(identifier);
      branches.renameBranch(branch, toBranch);
      if (branches.branchExists(branch) || !branches.branchExists(toBranch)) {
        throw PaimonCatalogException.failure(
            "Branch rename from %s to %s did not complete.", branch, toBranch);
      }
    } catch (PaimonCatalogException e) {
      throw e;
    } catch (Exception e) {
      if (isAlreadyExistsMessage(e)) {
        throw mapBranchTagException(e, Resource.BRANCH, toBranch);
      }
      throw mapBranchTagException(e, Resource.BRANCH, branch);
    }
  }

  /**
   * Fast-forwards a branch so that its head becomes the latest snapshot of the table.
   *
   * @param identifier the table identifier
   * @param branch the branch name
   */
  public void fastForwardBranch(Identifier identifier, String branch) {
    try (TableMutation ignored = new TableMutation(identifier)) {
      FileStoreTable target = getFileTable(identifier);
      BranchManager branches = target.branchManager();
      BranchManager.fastForwardValidate(branch, identifier.getBranchNameOrDefault());
      if (!branches.branchExists(branch)) {
        throw PaimonCatalogException.notFound(
            Resource.BRANCH, branch, "Branch %s does not exist.", branch);
      }
      Long firstSnapshot = target.snapshotManager().copyWithBranch(branch).earliestSnapshotId();
      if (firstSnapshot == null) {
        throw PaimonCatalogException.invalid("Branch %s has no snapshot to fast-forward.", branch);
      }
      validateFastForwardSchemas(target.schemaManager(), branch);
      // Fence pending writers before touching history, even if the native copy fails midway.
      rotateTableUuid(target.fileIO(), identityPath(identifier, target));
      new PaimonFastForward(target.fileIO(), target.location())
          .run(
              identifier.getBranchNameOrDefault(),
              branch,
              firstSnapshot,
              () -> branches.fastForward(branch));
    } catch (PaimonCatalogException e) {
      throw e;
    } catch (Exception e) {
      throw mapBranchTagException(e, Resource.BRANCH, branch);
    }
  }

  /**
   * Lists all tag names of a table in ascending order.
   *
   * @param identifier the table identifier
   * @return the tag names
   */
  public List<String> listTags(Identifier identifier) {
    try (TableRead ignored = new TableRead(identifier)) {
      try {
        List<String> tags = new ArrayList<>(tagManager(identifier).allTagNames());
        tags.sort(Comparator.naturalOrder());
        return tags;
      } catch (PaimonCatalogException e) {
        throw e;
      } catch (Exception e) {
        throw mapBranchTagException(e, Resource.TAG, null);
      }
    }
  }

  /**
   * Loads a tag.
   *
   * @param identifier the table identifier
   * @param tagName the tag name
   * @return the tag metadata
   */
  public Tag getTag(Identifier identifier, String tagName) {
    try (TableRead ignored = new TableRead(identifier)) {
      TagManager tagManager = tagManager(identifier);
      Optional<Tag> tag;
      try {
        tag = tagManager.get(tagName);
      } catch (PaimonCatalogException e) {
        throw e;
      } catch (Exception e) {
        throw mapBranchTagException(e, Resource.TAG, tagName);
      }
      if (!tag.isPresent()) {
        throw PaimonCatalogException.notFound(
            Resource.TAG,
            tagName,
            "Tag %s of table %s does not exist.",
            tagName,
            identifier.getFullName());
      }
      return tag.get();
    }
  }

  /**
   * Creates a tag on the latest snapshot or a given snapshot id, with an optional retention
   * duration.
   *
   * @param identifier the table identifier
   * @param tagName the tag name
   * @param snapshotId the snapshot id to tag, null for the latest snapshot
   * @param timeRetained the retention duration string, may be null
   */
  public void createTag(
      Identifier identifier,
      String tagName,
      @Nullable Long snapshotId,
      @Nullable String timeRetained) {
    try (TableMutation ignored = new TableMutation(identifier)) {
      FileStoreTable table = getFileTable(identifier);
      Duration retained = null;
      if (timeRetained != null) {
        try {
          retained = TimeUtils.parseDuration(timeRetained);
        } catch (Exception e) {
          throw PaimonCatalogException.invalid("Invalid timeRetained format: %s", timeRetained);
        }
      }
      try {
        if (snapshotId == null) {
          Snapshot latest = table.snapshotManager().latestSnapshot();
          if (latest == null) {
            throw snapshotNotExist(identifier, "latest");
          }
          if (retained == null) {
            table.createTag(tagName, latest.id());
          } else {
            table.createTag(tagName, latest.id(), retained);
          }
        } else {
          if (retained == null) {
            table.createTag(tagName, snapshotId);
          } else {
            table.createTag(tagName, snapshotId, retained);
          }
        }
        if (!table.tagManager().tagExists(tagName)) {
          throw PaimonCatalogException.failure("Tag %s was not created.", tagName);
        }
      } catch (PaimonCatalogException e) {
        throw e;
      } catch (Exception e) {
        if (isNotExistMessage(e) && messageContains(e, "snapshot")) {
          String missingSnapshot = snapshotId == null ? "latest" : String.valueOf(snapshotId);
          throw mapBranchTagException(e, Resource.SNAPSHOT, missingSnapshot);
        }
        throw mapBranchTagException(e, Resource.TAG, tagName);
      }
    }
  }

  /**
   * Deletes a tag.
   *
   * @param identifier the table identifier
   * @param tagName the tag name
   */
  public void deleteTag(Identifier identifier, String tagName) {
    try (TableMutation ignored = new TableMutation(identifier)) {
      try {
        FileStoreTable table = getFileTable(identifier);
        table.deleteTag(tagName);
        // Paimon uses deleteQuietly. Check under the same lock that excludes recreation.
        if (table.tagManager().tagExists(tagName)) {
          throw PaimonCatalogException.failure("Tag %s still exists after deletion.", tagName);
        }
      } catch (PaimonCatalogException e) {
        throw e;
      } catch (Exception e) {
        throw mapBranchTagException(e, Resource.TAG, tagName);
      }
    }
  }

  /**
   * Rolls a table back to a snapshot. When {@code fromSnapshot} is given it must equal the current
   * latest snapshot id (optimistic-concurrency precondition of the protocol).
   *
   * @param identifier the table identifier
   * @param snapshotId the target snapshot id
   * @param fromSnapshot the expected current latest snapshot id, may be null
   */
  public void rollbackTable(Identifier identifier, long snapshotId, @Nullable Long fromSnapshot) {
    rollbackWithPrecondition(
        identifier,
        fromSnapshot,
        table -> {
          if (snapshotMissing(table, snapshotId)) {
            throw snapshotNotExist(identifier, String.valueOf(snapshotId));
          }
          table.rollbackTo(snapshotId);
        });
  }

  /**
   * Rolls a table back to a tag when the current snapshot matches the optional precondition.
   *
   * @param identifier the table identifier
   * @param tagName the tag name
   * @param fromSnapshot the expected current latest snapshot id, may be null
   */
  public void rollbackTableToTag(
      Identifier identifier, String tagName, @Nullable Long fromSnapshot) {
    rollbackWithPrecondition(
        identifier,
        fromSnapshot,
        table -> {
          if (!table.tagManager().get(tagName).isPresent()) {
            throw PaimonCatalogException.notFound(
                Resource.TAG,
                tagName,
                "Tag %s of table %s does not exist.",
                tagName,
                identifier.getFullName());
          }
          table.rollbackTo(tagName);
        });
  }

  /**
   * Registers an existing table location as a table of this catalog (external table).
   *
   * @param identifier the table identifier
   * @param path the table location path
   */
  public void registerTable(Identifier identifier, String path) {
    validateTableLocation(path);
    getDatabase(identifier.getDatabaseName());
    try (TableMutation ignored = new TableMutation(identifier)) {
      recoverFastForward(identifier);
      catalog.registerTable(identifier, path);
    } catch (Catalog.TableAlreadyExistException e) {
      throw PaimonCatalogException.alreadyExists(
          Resource.TABLE,
          identifier.getObjectName(),
          "Table %s already exists.",
          identifier.getFullName());
    }
  }

  /**
   * Loads the native file store table without initializing its persistent identity.
   *
   * @param identifier the table identifier
   * @return the native file store table
   */
  public FileStoreTable getFileTable(Identifier identifier) {
    try (TableRead ignored = new TableRead(identifier)) {
      recoverFastForward(identifier);
      Table table = getTableOrThrow(identifier);
      if (!(table instanceof FileStoreTable)) {
        throw PaimonCatalogException.unsupported(
            "Table %s is not backed by a file store and is not supported by the REST server.",
            identifier.getFullName());
      }
      FileStoreTable fileTable = (FileStoreTable) table;
      // Older servers allowed ALTER to persist a branch on main. Keep all reads, commits
      // and maintenance operations on the branch named by the request.
      String configured = fileTable.options().get(CoreOptions.BRANCH.key());
      if (configured != null && !configured.equals(identifier.getBranchNameOrDefault())) {
        Map<String, String> options = new HashMap<>(fileTable.schema().options());
        options.put(CoreOptions.BRANCH.key(), identifier.getBranchNameOrDefault());
        return fileTable.copy(fileTable.schema().copy(options));
      }
      return fileTable;
    }
  }

  /**
   * Closes the wrapped catalog.
   *
   * @throws IOException if the catalog fails to close
   */
  @Override
  public void close() throws IOException {
    try {
      catalog.close();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException("Failed to close Paimon catalog " + catalogName, e);
    }
  }

  // ------------------------------------------------------------------
  // Private helpers
  // ------------------------------------------------------------------

  private static void validateMutableProperty(String key) {
    if (CoreOptions.BRANCH.key().equals(key)) {
      throw PaimonCatalogException.invalid(
          "Select a branch with the table identifier, not a table property.");
    }
    if (TABLE_UUID_OPTION.equals(key) || WRITER_SUFFIX_OPTION.equals(key)) {
      throw PaimonCatalogException.invalid("Table identity property is reserved: %s", key);
    }
  }

  private void validateTableLocation(String path) {
    if (path == null || path.trim().isEmpty()) {
      throw PaimonCatalogException.invalid("Table location path must not be blank.");
    }
    String warehouse = catalogOptions.get(CatalogOptions.WAREHOUSE);
    if (warehouse == null || warehouse.trim().isEmpty()) {
      throw PaimonCatalogException.unsupported(
          "External table registration requires a configured catalog warehouse.");
    }
    URI locationUri = parseLocationUri(path, "table location");
    URI warehouseUri = parseLocationUri(warehouse, "catalog warehouse");
    if (locationUri.getQuery() != null || locationUri.getFragment() != null) {
      throw PaimonCatalogException.invalid(
          "Table location must not contain query parameters or fragments: %s", path);
    }
    String locationScheme = normalizeScheme(locationUri);
    String warehouseScheme = normalizeScheme(warehouseUri);
    if (!warehouseScheme.equals(locationScheme)) {
      throw PaimonCatalogException.invalid(
          "Table location scheme must match the catalog warehouse.");
    }
    String locationAuthority = normalizeAuthority(locationUri, locationScheme);
    String warehouseAuthority = normalizeAuthority(warehouseUri, warehouseScheme);
    if (!warehouseAuthority.equals(locationAuthority)) {
      throw PaimonCatalogException.invalid(
          "Table location authority must match the catalog warehouse.");
    }
    String rawPath = locationUri.getPath();
    String warehousePath = warehouseUri.getPath();
    if (rawPath == null || warehousePath == null || hasParentTraversal(rawPath)) {
      throw PaimonCatalogException.invalid("Invalid table location path: %s", path);
    }
    String normalizedLocation = locationUri.normalize().getPath();
    String normalizedWarehouse = warehouseUri.normalize().getPath();
    String warehousePrefix =
        normalizedWarehouse.endsWith("/") ? normalizedWarehouse : normalizedWarehouse + "/";
    if (normalizedLocation.equals(warehousePrefix)
        || !normalizedLocation.startsWith(warehousePrefix)) {
      throw PaimonCatalogException.invalid(
          "Table location must be within the catalog warehouse directory.");
    }
  }

  private static URI parseLocationUri(String raw, String label) {
    try {
      return new URI(raw);
    } catch (URISyntaxException e) {
      throw PaimonCatalogException.invalid("Invalid %s URI: %s", label, raw);
    }
  }

  private static String normalizeScheme(URI uri) {
    return uri.getScheme() == null ? "file" : uri.getScheme().toLowerCase(Locale.ROOT);
  }

  private static String normalizeAuthority(URI uri, String scheme) {
    String authority = uri.getAuthority();
    if (authority == null) {
      return "";
    }
    return "file".equals(scheme) && authority.isEmpty() ? "" : authority.toLowerCase(Locale.ROOT);
  }

  private static boolean hasParentTraversal(String path) {
    for (String segment : path.split("/")) {
      if ("..".equals(segment)) {
        return true;
      }
    }
    return false;
  }

  private static String errorMessage(Throwable error) {
    return error.getMessage() == null ? "" : error.getMessage();
  }

  private static boolean messageContains(Throwable error, String needle) {
    return errorMessage(error).toLowerCase(Locale.ROOT).contains(needle);
  }

  private static boolean isAlreadyExistsMessage(Throwable error) {
    return messageContains(error, "already exists");
  }

  private static boolean isNotExistMessage(Throwable error) {
    String lowered = errorMessage(error).toLowerCase(Locale.ROOT);
    return lowered.contains("not exist")
        || lowered.contains("doesn't exist")
        || lowered.contains("does not exist");
  }

  private Catalog backend() {
    Catalog backend = catalog;
    while (backend instanceof DelegateCatalog) {
      backend = ((DelegateCatalog) backend).wrapped();
    }
    return backend;
  }

  // The filesystem catalog omits a table while its schema directory is being replaced.
  // Inspect only missing names, then list again after any in-flight replacement has finished.
  private boolean recoverMissingTables(FileSystemCatalog fs, String database, List<String> tables)
      throws IOException {
    Set<String> visible = new HashSet<>(tables);
    boolean retry = false;
    for (FileStatus entry : fs.fileIO().listDirectories(fs.newDatabasePath(database))) {
      String name = entry.getPath().getName();
      if (visible.contains(name)) {
        continue;
      }
      Identifier identifier = Identifier.create(database, name);
      try (TableRead ignored = new TableRead(identifier)) {
        recoverFastForward(identifier);
        retry = true;
      }
    }
    return retry;
  }

  private void recoverFastForward(Identifier identifier) {
    // Resolve the location without loading a schema. The native copy may have deleted schema-0
    // just before the server stopped, in which case catalog.getTable would report a missing table.
    Catalog backend = backend();
    if (!(backend instanceof AbstractCatalog)) {
      return;
    }
    AbstractCatalog nativeCatalog = (AbstractCatalog) backend;
    Identifier base = baseTable(identifier);
    PaimonFastForward recovery =
        new PaimonFastForward(nativeCatalog.fileIO(), nativeCatalog.getTableLocation(base));
    try {
      if (recovery.pending()) {
        // Concurrent readers share the lifecycle lock. Only the first one has to restore.
        synchronized (TABLE_LIFECYCLE.get(base)) {
          recovery.recover();
        }
      }
    } catch (IOException e) {
      throw PaimonCatalogException.failure(
          e, "Cannot recover fast-forward for %s", base.getFullName());
    }
  }

  private Table loadFreshTable(Identifier identifier) throws Catalog.TableNotExistException {
    catalog.invalidateTable(identifier);
    return catalog.getTable(identifier);
  }

  private Table getTableOrThrow(Identifier identifier) {
    try {
      return loadFreshTable(identifier);
    } catch (Catalog.TableNotExistException e) {
      throw tableNotExist(identifier);
    }
  }

  private PaimonCatalogException tableNotExist(Identifier identifier) {
    return PaimonCatalogException.notFound(
        Resource.TABLE,
        identifier.getObjectName(),
        "Table %s does not exist.",
        identifier.getFullName());
  }

  private PaimonCatalogException databaseNotExist(String name) {
    return PaimonCatalogException.notFound(
        Resource.DATABASE, name, "Database %s does not exist.", name);
  }

  private PaimonCatalogException snapshotNotExist(Identifier identifier, String version) {
    return PaimonCatalogException.notFound(
        Resource.SNAPSHOT,
        version,
        "Snapshot %s of table %s does not exist.",
        version,
        identifier.getFullName());
  }

  private static boolean isMain(Identifier identifier) {
    return BranchManager.isMainBranch(identifier.getBranchNameOrDefault());
  }

  private static void restoreDataFilePrefix(Map<String, String> options) {
    // A copied REST schema includes the writer suffix. Never infer it from a UUID-shaped user
    // prefix, and keep a replacement prefix supplied by the caller.
    String suffix = options.remove(WRITER_SUFFIX_OPTION);
    String key = CoreOptions.DATA_FILE_PREFIX.key();
    String prefix = options.get(key);
    if (suffix != null && !suffix.isEmpty() && prefix != null && prefix.endsWith(suffix)) {
      options.put(key, prefix.substring(0, prefix.length() - suffix.length()));
    }
  }

  private static String dataFilePrefix(FileStoreTable table, String id) {
    String prefix =
        table
            .options()
            .getOrDefault(
                CoreOptions.DATA_FILE_PREFIX.key(), CoreOptions.DATA_FILE_PREFIX.defaultValue());
    return prefix + writerSuffix(id);
  }

  private static String writerSuffix(String id) {
    return id + "-";
  }

  private static void validateDataFiles(
      FileStoreTable table, String id, @Nullable Snapshot latest, Snapshot snapshot) {
    // A restored committer can submit old files with a freshly loaded table UUID. The file
    // prefix identifies the table or branch that prepared the files before the checkpoint.
    if (Long.valueOf(0).equals(snapshot.deltaManifestListSize())
        && snapshot.deltaRecordCount() == 0
        && snapshot.totalRecordCount() == 0) {
      return;
    }
    String prefix = dataFilePrefix(table, id);
    ManifestFile files = table.store().manifestFileFactory().create();
    boolean compaction = snapshot.commitKind() == Snapshot.CommitKind.COMPACT;
    Map<String, ManifestEntry> promotions = new HashMap<>();
    Set<FileEntry.Identifier> removed = new HashSet<>();
    for (ManifestFileMeta manifest :
        table.store().manifestListFactory().create().readDeltaManifests(snapshot)) {
      for (ManifestEntry entry : files.read(manifest.fileName())) {
        if (entry.fileName().startsWith(prefix)) {
          continue;
        }
        if (entry.kind() == FileKind.DELETE) {
          if (compaction) {
            removed.add(entry.identifier());
          }
          continue;
        }
        if (!compaction || entry.level() <= 0 || promotions.containsKey(entry.fileName())) {
          throw staleDataFile();
        }
        promotions.put(entry.fileName(), entry);
      }
    }
    if (promotions.isEmpty()) {
      return;
    }
    if (latest == null || removed.isEmpty()) {
      throw staleDataFile();
    }
    validatePromotions(table, latest, promotions, removed);
  }

  // Compaction can promote an existing file to a higher level without rewriting it. Only accept
  // that exact file if the same commit removes its old level from the current snapshot.
  private static void validatePromotions(
      FileStoreTable table,
      Snapshot latest,
      Map<String, ManifestEntry> promotions,
      Set<FileEntry.Identifier> removed) {
    for (ManifestEntry live :
        table
            .store()
            .newScan()
            .withSnapshot(latest)
            .withDataFileNameFilter(promotions::containsKey)
            .plan()
            .files()) {
      ManifestEntry promoted = promotions.get(live.fileName());
      if (promoted != null
          && removed.contains(live.identifier())
          && live.level() < promoted.level()
          && live.upgrade(promoted.level()).equals(promoted)) {
        promotions.remove(live.fileName());
      }
    }
    if (!promotions.isEmpty()) {
      throw staleDataFile();
    }
  }

  private static PaimonCatalogException staleDataFile() {
    return PaimonCatalogException.conflict(
        "Data file does not belong to the current table or branch. Reload the target and prepare the write again.");
  }

  private static void validateFastForwardSchemas(SchemaManager target, String branch) {
    // A restored Flink committer can reload the new UUID and submit files written with any
    // earlier schema ID. Removing a version would also allow that ID to be reused later.
    SchemaManager source = target.copyWithBranch(branch);
    for (long id : target.listAllIds()) {
      if (!source.schemaExists(id)) {
        throw PaimonCatalogException.conflict(
            "Cannot fast-forward from branch %s: target schema %s is missing on the source.",
            branch, id);
      }
      TableSchema existing = target.schema(id);
      TableSchema incoming = source.schema(id);
      // Ignore the schema creation timestamp, but retain field IDs and their allocation history.
      if (existing.version() != incoming.version()
          || existing.highestFieldId() != incoming.highestFieldId()
          || !existing.toSchema().equals(incoming.toSchema())) {
        throw PaimonCatalogException.conflict(
            "Cannot fast-forward from branch %s: schema %s has conflicting definitions.",
            branch, id);
      }
    }
  }

  private static Path identityPath(Identifier identifier, FileStoreTable table) {
    return new Path(
        BranchManager.branchPath(table.location(), identifier.getBranchNameOrDefault()),
        TABLE_UUID_FILE);
  }

  private static Path stagedIdentity(Path path) {
    return new Path(path.getParent(), TABLE_UUID_FILE + ".next");
  }

  private static void rotateTableUuid(FileIO io, Path path) throws IOException {
    Path staged = stagedIdentity(path);
    if (io.exists(staged)) {
      // A previous attempt may already have exposed this UUID to a writer. Finish that
      // publication before generating a distinct identity for this fast-forward.
      publishTableUuid(io, path, staged);
    }
    if (!io.tryToWriteAtomic(staged, UUID.randomUUID().toString())) {
      throw new IOException("Could not stage a new table identity at " + staged);
    }
    publishTableUuid(io, path, staged);
  }

  private static void publishTableUuid(FileIO io, Path path, Path staged) throws IOException {
    // FileIO.rename need not replace an existing destination. The staged file remains
    // authoritative across an interruption between deleting the old file and renaming.
    if ((io.exists(path) && !io.delete(path, false)) || !io.rename(staged, path)) {
      throw new IOException("Could not publish the new table identity at " + path);
    }
  }

  @Nullable
  private String loadTableUuid(Identifier identifier, FileStoreTable table) throws IOException {
    // A fast-forward replaces the target's writer identity without changing schema options.
    // The file takes precedence over the initial rest.uuid copied from main into branch schemas.
    Path path = identityPath(identifier, table);
    FileIO io = table.fileIO();
    Path staged = stagedIdentity(path);
    if (io.exists(staged)) {
      path = staged;
    } else if (!io.exists(path)) {
      return isMain(identifier) ? table.options().get(TABLE_UUID_OPTION) : null;
    }
    String uuid = io.readFileUtf8(path);
    return uuid.isBlank() ? null : uuid;
  }

  private <T> T withTableLock(Identifier identifier, FileStoreTable table, Callable<T> action)
      throws Exception {
    try (TableRead ignored = new TableRead(identifier)) {
      return withSnapshotLock(identifier, table, action);
    }
  }

  private static Identifier baseTable(Identifier identifier) {
    return Identifier.create(identifier.getDatabaseName(), identifier.getTableName());
  }

  private static <T> T withSnapshotLock(
      Identifier identifier, FileStoreTable table, Callable<T> action) throws Exception {
    CatalogEnvironment environment = table.catalogEnvironment();
    CatalogLockFactory factory = environment.lockFactory();
    if (factory == null) {
      java.util.concurrent.locks.Lock lock = LOCAL_TABLE_LOCKS.get(table.location().toString());
      lock.lock();
      try {
        return action.call();
      } finally {
        lock.unlock();
      }
    }
    Identifier lockIdentifier =
        new Identifier(
            identifier.getDatabaseName(), identifier.getTableName(), identifier.getBranchName());
    try (Lock lock =
        Lock.fromCatalog(factory.createLock(environment.lockContext()), lockIdentifier)) {
      return lock.runWithLock(action);
    }
  }

  private static final class TableRead implements AutoCloseable {
    private final java.util.concurrent.locks.Lock lock;

    private TableRead(Identifier identifier) {
      lock = TABLE_LIFECYCLE.get(baseTable(identifier)).readLock();
      lock.lock();
    }

    @Override
    public void close() {
      lock.unlock();
    }
  }

  private static final class TableMutation implements AutoCloseable {
    private final List<java.util.concurrent.locks.Lock> locks = new ArrayList<>();

    private TableMutation(Identifier... identifiers) {
      List<Identifier> keys = new ArrayList<>();
      List<String> databases = new ArrayList<>();
      for (Identifier identifier : identifiers) {
        keys.add(baseTable(identifier));
        databases.add(identifier.getDatabaseName());
      }
      // Always lock databases before tables. Order both sets for cross-database renames.
      for (ReadWriteLock stripe : DATABASE_LIFECYCLE.bulkGet(databases)) {
        locks.add(stripe.readLock());
      }
      for (ReadWriteLock stripe : TABLE_LIFECYCLE.bulkGet(keys)) {
        locks.add(stripe.writeLock());
      }
      locks.forEach(java.util.concurrent.locks.Lock::lock);
    }

    @Override
    public void close() {
      for (int i = locks.size() - 1; i >= 0; i--) {
        locks.get(i).unlock();
      }
    }
  }

  private void rollbackWithPrecondition(
      Identifier identifier, @Nullable Long fromSnapshot, Consumer<FileStoreTable> rollback) {
    FileStoreTable table = getFileTable(identifier);
    try {
      withTableLock(
          identifier,
          table,
          () -> {
            FileStoreTable current = getFileTable(identifier);
            if (fromSnapshot != null) {
              Long latest = current.snapshotManager().latestSnapshotId();
              if (!fromSnapshot.equals(latest)) {
                throw PaimonCatalogException.invalid(
                    "Latest snapshot %s is not %s", latest, fromSnapshot);
              }
            }
            rollback.accept(current);
            return null;
          });
    } catch (PaimonCatalogException e) {
      throw e;
    } catch (Exception e) {
      throw PaimonCatalogException.failure(
          e, "Failed to roll back table %s: %s", identifier.getFullName(), errorMessage(e));
    }
  }

  private static void createBranch(FileStoreTable table, String branch, @Nullable String fromTag) {
    BranchManager branches = table.branchManager();
    boolean filesystem = branches instanceof FileSystemBranchManager;
    if (filesystem) {
      BranchManager.validateBranch(branch);
      if (branches.branchExists(branch)) {
        throw PaimonCatalogException.alreadyExists(
            Resource.BRANCH, branch, "Branch %s already exists.", branch);
      }
    }
    try {
      if (fromTag == null) {
        branches.createBranch(branch);
      } else {
        branches.createBranch(branch, fromTag);
      }
    } catch (RuntimeException failure) {
      // The filesystem manager wraps copy errors in a RuntimeException. Never clean up
      // a name conflict or a branch that was already present before this request.
      if (filesystem && failure.getCause() instanceof IOException) {
        discardPartialBranch(branches, branch, failure);
      }
      throw failure;
    }
    if (!branches.branchExists(branch)) {
      throw PaimonCatalogException.failure("Branch %s was not created.", branch);
    }
    if (filesystem && !hasBranchMetadata(table, branch, fromTag)) {
      PaimonCatalogException failure =
          PaimonCatalogException.failure("Branch %s has incomplete metadata.", branch);
      discardPartialBranch(branches, branch, failure);
      throw failure;
    }
  }

  private static boolean hasBranchMetadata(
      FileStoreTable table, String branch, @Nullable String fromTag) {
    long lastSchema = table.schema().id();
    if (fromTag != null) {
      Tag source = table.tagManager().getOrThrow(fromTag);
      if (!table.tagManager().copyWithBranch(branch).tagExists(fromTag)
          || !table.snapshotManager().copyWithBranch(branch).snapshotExists(source.id())) {
        return false;
      }
      lastSchema = source.schemaId();
    }
    // Branch creation copies all retained schema versions through the fork point.
    SchemaManager source = table.schemaManager();
    Set<Long> copied = new HashSet<>(source.copyWithBranch(branch).listAllIds());
    for (long id : source.listAllIds()) {
      if (id <= lastSchema && !copied.contains(id)) {
        return false;
      }
    }
    return copied.contains(lastSchema);
  }

  private static void discardPartialBranch(
      BranchManager branches, String branch, RuntimeException failure) {
    try {
      if (branches.branchExists(branch)) {
        dropBranch(branches, branch);
      }
    } catch (RuntimeException cleanupFailure) {
      failure.addSuppressed(cleanupFailure);
    }
  }

  private static void dropBranch(BranchManager branches, String branch) {
    branches.dropBranch(branch);
    if (branches.branchExists(branch)) {
      throw PaimonCatalogException.failure("Branch %s still exists after deletion.", branch);
    }
  }

  private BranchManager branchManager(Identifier identifier) {
    return getFileTable(identifier).branchManager();
  }

  private TagManager tagManager(Identifier identifier) {
    return getFileTable(identifier).tagManager();
  }

  private boolean snapshotMissing(FileStoreTable table, long snapshotId) {
    try {
      return table.snapshotManager().tryGetSnapshot(snapshotId) == null;
    } catch (FileNotFoundException e) {
      return true;
    }
  }

  /**
   * Maps Paimon's message-based branch/tag errors to protocol errors: "already exists" becomes 409
   * and "not exist"/"doesn't exist" becomes 404, mirroring the reference REST server.
   */
  private RuntimeException mapBranchTagException(
      Exception e, Resource resourceType, @Nullable String resourceName) {
    String message = errorMessage(e);
    if (isAlreadyExistsMessage(e)) {
      return PaimonCatalogException.alreadyExists(
          resourceType, resourceName, e, "Resource %s already exists.", resourceName);
    }
    if (isNotExistMessage(e)) {
      return PaimonCatalogException.notFound(
          resourceType, resourceName, e, "Resource %s does not exist.", resourceName);
    }
    return PaimonCatalogException.failure(
        e, "Operation failed: %s", message.isEmpty() ? e.getClass().getSimpleName() : message);
  }

  /** A loaded table and the identity associated with its current incarnation. */
  public static final class LoadedTable {
    private final FileStoreTable table;
    private final String id;

    private LoadedTable(FileStoreTable table, String id) {
      this.table = table;
      this.id = id;
    }

    /**
     * @return the native table
     */
    public FileStoreTable table() {
      return table;
    }

    /**
     * @return the persistent table identity
     */
    public String id() {
      return id;
    }

    /**
     * @return the data file prefix for the current table or branch
     */
    public String dataFilePrefix() {
      return PaimonCatalogWrapper.dataFilePrefix(table, id);
    }

    /**
     * Adds the current writer prefix and its removable suffix to a REST schema.
     *
     * @param options the response's copy of the table options
     */
    public void applyWriterOptions(Map<String, String> options) {
      options.put(CoreOptions.DATA_FILE_PREFIX.key(), dataFilePrefix());
      options.put(WRITER_SUFFIX_OPTION, writerSuffix(id));
    }
  }

  /** Result of a database alter operation. */
  public static class AlterDatabaseResult {

    private final List<String> removed;
    private final List<String> updated;
    private final List<String> missing;

    /**
     * Creates a result.
     *
     * @param removed the keys that were removed
     * @param updated the keys that were updated
     * @param missing the requested removals that did not exist
     */
    public AlterDatabaseResult(List<String> removed, List<String> updated, List<String> missing) {
      this.removed = removed;
      this.updated = updated;
      this.missing = missing;
    }

    /**
     * Returns the removed keys.
     *
     * @return removed keys
     */
    public List<String> removed() {
      return removed;
    }

    /**
     * Returns the updated keys.
     *
     * @return updated keys
     */
    public List<String> updated() {
      return updated;
    }

    /**
     * Returns the missing keys.
     *
     * @return missing keys
     */
    public List<String> missing() {
      return missing;
    }
  }
}
