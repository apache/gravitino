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
package org.apache.gravitino.iceberg.common.ops;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.hadoop.fs.FileSystemUtils;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergCatalogBackend;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.common.cache.SupportsMetadataLocation;
import org.apache.gravitino.iceberg.common.cache.TableMetadataCache;
import org.apache.gravitino.iceberg.common.utils.IcebergCatalogUtil;
import org.apache.gravitino.iceberg.common.utils.IcebergTableLocationResolver;
import org.apache.gravitino.iceberg.common.utils.IcebergTableLocationUtils;
import org.apache.gravitino.utils.ClassUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.UnsupportedFileSystemException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.jdbc.JdbcCatalogWithMetadataLocationSupport;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTCatalogProperties.SnapshotMode;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterViewRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.ImmutableLoadViewResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.apache.iceberg.rest.responses.UpdateNamespacePropertiesResponse;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.view.BaseView;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewMetadataParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A wrapper for Iceberg catalog backend, provides the common interface for Iceberg REST server and
 * Gravitino Iceberg catalog.
 */
public class IcebergCatalogWrapper implements AutoCloseable {

  public static final Logger LOG = LoggerFactory.getLogger(IcebergCatalogWrapper.class);

  /** Format versions a table can be created with: the versions the Iceberg table spec defines. */
  private static final int MIN_FORMAT_VERSION = 1;

  private static final int MAX_FORMAT_VERSION = 3;

  // Iceberg JdbcCatalog declares iceberg_namespace_properties.property_value as VARCHAR(1000).
  private static final int MAX_JDBC_NAMESPACE_PROPERTY_VALUE_LENGTH = 1000;

  private static final int STORAGE_LOCATION_CACHE_MAX_SIZE = 10_000;

  private final Object initializationLock = new Object();
  private volatile Catalog catalog;
  private volatile SupportsNamespaces asNamespaceCatalog;
  private final IcebergCatalogBackend catalogBackend;
  private final IcebergConfig icebergConfig;
  private volatile TableMetadataCache metadataCache;
  private final Configuration configuration;
  // Iceberg metadata files are immutable per metadata_location, so caching the effective storage
  // roots (location, write.data.path, write.metadata.path) by normalized pointer avoids repeated
  // metadata reads across overlap checks while automatically reflecting any new commit pointer.
  private final Cache<String, List<String>> storageLocationsByMetadataLocation =
      Caffeine.newBuilder().maximumSize(STORAGE_LOCATION_CACHE_MAX_SIZE).build();

  public IcebergCatalogWrapper(IcebergConfig icebergConfig) {
    this.icebergConfig = icebergConfig;
    this.catalogBackend =
        IcebergCatalogBackend.valueOf(
            icebergConfig.get(IcebergConfig.CATALOG_BACKEND).toUpperCase(Locale.ROOT));
    if (!IcebergCatalogBackend.MEMORY.equals(catalogBackend)
        && !IcebergCatalogBackend.REST.equals(catalogBackend)) {
      // check whether IcebergConfig.CATALOG_WAREHOUSE exists
      if (StringUtils.isBlank(icebergConfig.get(IcebergConfig.CATALOG_WAREHOUSE))) {
        throw new IllegalArgumentException("The 'warehouse' parameter must have a value.");
      }
    }
    Map<String, String> catalogPropertiesMap = icebergConfig.getIcebergCatalogProperties();
    this.configuration = FileSystemUtils.createConfiguration(null, catalogPropertiesMap);
  }

  public Catalog getCatalog() {
    Catalog loadedCatalog = catalog;
    if (loadedCatalog != null) {
      return loadedCatalog;
    }

    synchronized (initializationLock) {
      if (catalog == null) {
        catalog = IcebergCatalogUtil.loadCatalogBackend(catalogBackend, icebergConfig);
      }
      return catalog;
    }
  }

  public IcebergConfig getIcebergConfig() {
    return icebergConfig;
  }

  /**
   * Invalidates cached metadata before a subclass changes or removes a table.
   *
   * @param tableIdentifier the table whose cached metadata must be invalidated
   */
  protected void invalidateTableMetadata(TableIdentifier tableIdentifier) {
    getMetadataCache().invalidate(tableIdentifier);
  }

  private SupportsNamespaces getNamespaceCatalog() {
    SupportsNamespaces namespaceCatalog = asNamespaceCatalog;
    if (namespaceCatalog != null) {
      return namespaceCatalog;
    }

    synchronized (initializationLock) {
      if (asNamespaceCatalog == null) {
        Catalog loadedCatalog = getCatalog();
        if (loadedCatalog instanceof SupportsNamespaces) {
          asNamespaceCatalog = (SupportsNamespaces) loadedCatalog;
        }
      }
      return asNamespaceCatalog;
    }
  }

  private TableMetadataCache getMetadataCache() {
    TableMetadataCache cache = metadataCache;
    if (cache != null) {
      return cache;
    }

    synchronized (initializationLock) {
      if (metadataCache == null) {
        metadataCache = loadTableMetadataCache(icebergConfig, getCatalog());
      }
      return metadataCache;
    }
  }

  private void validateNamespace(Optional<Namespace> namespace) {
    namespace.ifPresent(
        n -> Preconditions.checkArgument(!n.toString().isEmpty(), "Namespace couldn't be empty"));
    if (getNamespaceCatalog() == null) {
      throw new UnsupportedOperationException(
          "The underlying catalog doesn't support namespace operation");
    }
  }

  private ViewCatalog getViewCatalog() {
    Catalog loadedCatalog = getCatalog();
    if (!(loadedCatalog instanceof ViewCatalog)) {
      throw new UnsupportedOperationException(
          "The underlying catalog '" + loadedCatalog.name() + "' does not support view operations");
    }
    return (ViewCatalog) loadedCatalog;
  }

  public CreateNamespaceResponse createNamespace(CreateNamespaceRequest request) {
    validateNamespace(Optional.of(request.namespace()));
    validateNamespaceProperties(request.properties());
    return CatalogHandlers.createNamespace(getNamespaceCatalog(), request);
  }

  public void dropNamespace(Namespace namespace) {
    validateNamespace(Optional.of(namespace));
    CatalogHandlers.dropNamespace(getNamespaceCatalog(), namespace);
  }

  public GetNamespaceResponse loadNamespace(Namespace namespace) {
    validateNamespace(Optional.of(namespace));
    return CatalogHandlers.loadNamespace(getNamespaceCatalog(), namespace);
  }

  public boolean namespaceExists(Namespace namespace) {
    validateNamespace(Optional.of(namespace));
    return getNamespaceCatalog().namespaceExists(namespace);
  }

  public ListNamespacesResponse listNamespace(Namespace parent) {
    validateNamespace(Optional.empty());
    return CatalogHandlers.listNamespaces(getNamespaceCatalog(), parent);
  }

  public UpdateNamespacePropertiesResponse updateNamespaceProperties(
      Namespace namespace, UpdateNamespacePropertiesRequest updateNamespacePropertiesRequest) {
    validateNamespace(Optional.of(namespace));
    validateNamespaceProperties(updateNamespacePropertiesRequest.updates());
    return CatalogHandlers.updateNamespaceProperties(
        getNamespaceCatalog(), namespace, updateNamespacePropertiesRequest);
  }

  public LoadTableResponse registerTable(Namespace namespace, RegisterTableRequest request) {
    request.validate();
    validateTableLocation(request.metadataLocation());
    TableMetadata metadata =
        request instanceof RegisterTableRequestWithMetadata
            ? ((RegisterTableRequestWithMetadata) request).tableMetadata()
            : loadTableMetadataFromLocation(request.metadataLocation());
    validateTableLocation(metadata.location());
    validateStorageProperties(metadata.properties());
    Catalog loadedCatalog = getCatalog();
    // Subclasses can enforce additional registration invariants through the original API.
    if (loadedCatalog.getClass() == JdbcCatalogWithMetadataLocationSupport.class) {
      TableIdentifier identifier = TableIdentifier.of(namespace, request.name());
      getMetadataCache().invalidate(identifier);
      ((JdbcCatalogWithMetadataLocationSupport) loadedCatalog)
          .registerTableWithMetadata(identifier, metadata, request.overwrite());
      cacheTableStorageLocations(
          request.metadataLocation(),
          IcebergTableLocationResolver.extractStorageLocations(metadata));
      return LoadTableResponse.builder().withTableMetadata(metadata).build();
    }
    try {
      return CatalogHandlers.registerTable(getCatalog(), namespace, request);
    } catch (NotFoundException e) {
      // The metadata location comes from the request, so a file that does not exist is a client
      // error. 404 is reserved by the REST spec for a namespace that does not exist.
      throw new BadRequestException(
          "Cannot register table %s: metadata location %s does not exist",
          request.name(), request.metadataLocation());
    }
  }

  /**
   * Reload hadoop configuration, this is useful when the hadoop configuration UserGroupInformation
   * is shared by multiple threads. UserGroupInformation#authenticationMethod was first initialized
   * in KerberosClient, however, when switching to iceberg-rest thread,
   * UserGroupInformation#authenticationMethod will be reset to the default value; we need to
   * reinitialize it again.
   */
  public void reloadHadoopConf() {
    UserGroupInformation.setConfiguration(configuration);
  }

  public LoadTableResponse createTable(Namespace namespace, CreateTableRequest request) {
    request.validate();
    validateCreateRequest(request);
    validateTableLocation(request.location());
    validateStorageProperties(request.properties());
    validateInheritedLocation(namespace, request.location());
    Catalog loadedCatalog = getCatalog();
    LoadTableResponse loadTableResponse;
    try {
      if (request.stageCreate()) {
        return CatalogHandlers.stageTableCreate(loadedCatalog, namespace, request);
      }
      loadTableResponse = CatalogHandlers.createTable(loadedCatalog, namespace, request);
    } catch (UnsupportedOperationException e) {
      // Iceberg reports an invalid table definition, such as a transform the column type does
      // not support, as UnsupportedOperationException. createTable has no 406 response.
      throw new BadRequestException("Invalid table definition: %s", e.getMessage());
    }
    if (loadTableResponse != null) {
      TableIdentifier tableIdentifier = TableIdentifier.of(namespace, request.name());
      TableMetadata metadata = loadTableResponse.tableMetadata();
      getMetadataCache().updateTableMetadata(tableIdentifier, metadata);
      cacheTableStorageLocations(
          metadata.metadataFileLocation(),
          IcebergTableLocationResolver.extractStorageLocations(metadata));
    }
    return loadTableResponse;
  }

  public void dropTable(TableIdentifier tableIdentifier) {
    invalidateTableMetadata(tableIdentifier);
    CatalogHandlers.dropTable(getCatalog(), tableIdentifier);
  }

  public void purgeTable(TableIdentifier tableIdentifier) {
    invalidateTableMetadata(tableIdentifier);
    Table table = getCatalog().loadTable(tableIdentifier);
    if (!(table instanceof HasTableOperations)) {
      CatalogHandlers.purgeTable(getCatalog(), tableIdentifier);
      return;
    }
    // Iceberg drops the catalog entry first and then deletes the files, giving up on the first
    // file it cannot read (for example a missing manifest list). The request then fails although
    // the table is gone, and no request is left that could delete the files. Read the metadata
    // first, drop the entry, then delete every file that can still be reached.
    TableOperations ops = ((HasTableOperations) table).operations();
    TableMetadata metadata = ops.current();
    FileIO io = ops.io();
    if (!getCatalog().dropTable(tableIdentifier, false)) {
      throw new NoSuchTableException("Table does not exist: %s", tableIdentifier);
    }
    try {
      CatalogUtil.dropTableData(io, metadata);
    } catch (RuntimeException e) {
      LOG.warn(
          "Purge of {} could not read all table files ({}); deleting the files that can be read",
          tableIdentifier,
          e.getMessage());
      IcebergPurgeUtil.deleteReachableFiles(io, metadata);
    }
  }

  /**
   * Loads current {@link TableMetadata}, bypassing the response cache. Used by the async cleanup
   * path to snapshot the metadata location before dropping the catalog entry.
   *
   * @param tableIdentifier the table
   * @return its metadata
   */
  public TableMetadata loadTableMetadata(TableIdentifier tableIdentifier) {
    return ((BaseTable) getCatalog().loadTable(tableIdentifier)).operations().current();
  }

  /**
   * Loads table metadata directly from a metadata file location.
   *
   * @param metadataLocation metadata file location
   * @return parsed table metadata
   * @throws BadRequestException if the location is missing, not a metadata file, or uses a scheme
   *     the catalog cannot read
   * @throws RuntimeIOException for other IO failures (storage outage, credentials, timeouts)
   */
  public TableMetadata loadTableMetadataFromLocation(String metadataLocation) {
    validateTableLocation(metadataLocation);
    requireMetadataFileName(metadataLocation);
    try (FileIO fileIO = CatalogUtil.loadFileIO(fileIOImpl(), fileIOProperties(), null)) {
      try {
        return TableMetadataParser.read(fileIO, metadataLocation);
      } catch (NotFoundException e) {
        // Request-supplied location missing: client error. 404 is for missing namespace/table.
        LOG.info("Metadata location does not exist: {}", metadataLocation, e);
        throw new BadRequestException("Metadata location %s does not exist", metadataLocation);
      } catch (RuntimeIOException e) {
        // Unsupported scheme via cause type (not message text). Walk the chain in case FileIO
        // wraps UnsupportedFileSystemException deeper than getCause(). Other IO stays 5xx.
        for (Throwable t = e; t != null; t = t.getCause()) {
          if (t instanceof UnsupportedFileSystemException) {
            LOG.info(
                "Cannot read metadata location with unsupported scheme: {}", metadataLocation, e);
            throw new BadRequestException(
                "Cannot read metadata location %s: unsupported or unreadable scheme",
                metadataLocation);
          }
        }
        throw e;
      }
    }
  }

  /**
   * Returns the FileIO implementation configured for this catalog.
   *
   * @return the {@code io-impl} class, or the Iceberg default when unset
   */
  public String fileIOImpl() {
    String impl = icebergConfig.get(IcebergConfig.IO_IMPL);
    return StringUtils.isNotBlank(impl) ? impl : ResolvingFileIO.class.getName();
  }

  /**
   * Returns catalog properties used to reconstruct FileIO in a cleanup worker.
   *
   * @return catalog properties snapshotted at enqueue time
   */
  public Map<String, String> fileIOProperties() {
    return getIcebergConfig().getIcebergCatalogProperties();
  }

  public LoadTableResponse loadTable(TableIdentifier tableIdentifier) {
    Optional<TableMetadata> tableMetadataOptional =
        getMetadataCache().getTableMetadata(tableIdentifier);
    if (tableMetadataOptional.isPresent()) {
      return LoadTableResponse.builder().withTableMetadata(tableMetadataOptional.get()).build();
    }

    LoadTableResponse loadTableResponse =
        CatalogHandlers.loadTable(getCatalog(), tableIdentifier, SnapshotMode.ALL);
    if (loadTableResponse != null) {
      getMetadataCache().updateTableMetadata(tableIdentifier, loadTableResponse.tableMetadata());
    }
    return loadTableResponse;
  }

  /**
   * Retrieves the metadata file location for the specified table without loading full table
   * metadata. This is an optional fast path for catalogs that implement {@link
   * SupportsMetadataLocation}.
   *
   * @param tableIdentifier the table identifier
   * @return an Optional containing the metadata file location, or empty if the catalog doesn't
   *     support this operation
   */
  public Optional<String> getTableMetadataLocation(TableIdentifier tableIdentifier) {
    Catalog loadedCatalog = getCatalog();
    if (loadedCatalog instanceof SupportsMetadataLocation) {
      return Optional.ofNullable(
          ((SupportsMetadataLocation) loadedCatalog).metadataLocation(tableIdentifier));
    }
    return Optional.empty();
  }

  /**
   * Returns potential overlapping standard-layout table pointers without reading table metadata.
   *
   * @param location requested table location
   * @return candidate pointers, or empty when the backend has no bulk pointer lookup
   */
  public Optional<Map<TableIdentifier, String>> getTableMetadataLocationCandidates(
      String location) {
    return getTableMetadataLocationCandidates(location, null);
  }

  /**
   * Returns overlapping standard-layout pointers and an exact registration source pointer.
   *
   * @param location requested table location
   * @param metadataLocation requested metadata pointer, or null outside registration
   * @return candidate pointers, or empty when bulk lookup is unsupported
   */
  public Optional<Map<TableIdentifier, String>> getTableMetadataLocationCandidates(
      String location, @Nullable String metadataLocation) {
    Catalog loadedCatalog = getCatalog();
    if (loadedCatalog instanceof SupportsMetadataLocation) {
      return ((SupportsMetadataLocation) loadedCatalog)
          .metadataLocationCandidates(location, metadataLocation);
    }
    return Optional.empty();
  }

  /**
   * Returns current metadata pointers for all tables in the catalog without reading table metadata
   * files.
   *
   * @return all live table metadata pointers, or empty when bulk enumeration is unsupported
   */
  public Optional<Map<TableIdentifier, String>> getAllTableMetadataLocations() {
    Catalog loadedCatalog = getCatalog();
    if (loadedCatalog instanceof SupportsMetadataLocation) {
      return ((SupportsMetadataLocation) loadedCatalog).allTableMetadataLocations();
    }
    return Optional.empty();
  }

  /**
   * Looks up cached effective storage roots ({@code location}, {@code write.data.path}, {@code
   * write.metadata.path}) for an immutable metadata pointer.
   *
   * @param metadataLocation current table metadata pointer
   * @return cached effective storage roots if present
   */
  public Optional<List<String>> getCachedTableStorageLocations(@Nullable String metadataLocation) {
    String normalized = IcebergTableLocationUtils.normalize(metadataLocation);
    if (normalized.isEmpty()) {
      return Optional.empty();
    }
    return Optional.ofNullable(storageLocationsByMetadataLocation.getIfPresent(normalized));
  }

  /**
   * Caches effective storage roots for an immutable metadata pointer.
   *
   * @param metadataLocation current table metadata pointer
   * @param locations effective storage roots extracted from the metadata file
   */
  public void cacheTableStorageLocations(
      @Nullable String metadataLocation, List<String> locations) {
    String normalized = IcebergTableLocationUtils.normalize(metadataLocation);
    if (!normalized.isEmpty() && locations != null) {
      storageLocationsByMetadataLocation.put(normalized, List.copyOf(locations));
    }
  }

  public boolean tableExists(TableIdentifier tableIdentifier) {
    return getCatalog().tableExists(tableIdentifier);
  }

  /**
   * Returns whether the identifier resolves to a metadata table rather than to a table with that
   * name. For example, {@code db.t.files} resolves to the files table of {@code db.t} when the
   * namespace {@code db.t} has no table {@code files}.
   *
   * @param tableIdentifier the table identifier
   * @return true if loading the identifier returns a metadata table
   * @throws NoSuchTableException if neither exists
   */
  public boolean resolvesToMetadataTable(TableIdentifier tableIdentifier) {
    return getCatalog().loadTable(tableIdentifier) instanceof BaseMetadataTable;
  }

  public ListTablesResponse listTable(Namespace namespace) {
    return CatalogHandlers.listTables(getCatalog(), namespace);
  }

  public void renameTable(RenameTableRequest renameTableRequest) {
    getMetadataCache().invalidate(renameTableRequest.source());
    CatalogHandlers.renameTable(getCatalog(), renameTableRequest);
  }

  public LoadTableResponse updateTable(
      TableIdentifier tableIdentifier, UpdateTableRequest updateTableRequest) {
    validateStorageUpdates(updateTableRequest);
    getMetadataCache().invalidate(tableIdentifier);
    validateDefaultSpecAndSortOrder(tableIdentifier, updateTableRequest);
    // Staged create (AssertTableDoesNotExist) has no table to load yet; use the create-path
    // validator. Existing-table updates keep validateSchemaUpdates (loads the base).
    if (isStagedCreate(updateTableRequest)) {
      validateStagedCreateUpdates(updateTableRequest);
    } else {
      validateSchemaUpdates(tableIdentifier, updateTableRequest);
    }
    LoadTableResponse loadTableResponse;
    try {
      loadTableResponse =
          CatalogHandlers.updateTable(getCatalog(), tableIdentifier, updateTableRequest);
    } catch (UnsupportedOperationException e) {
      // As in createTable: an invalid update, not an unsupported operation. updateTable has no 406.
      throw new BadRequestException("Invalid table update: %s", e.getMessage());
    }
    if (loadTableResponse != null) {
      TableMetadata metadata = loadTableResponse.tableMetadata();
      getMetadataCache().updateTableMetadata(tableIdentifier, metadata);
      cacheTableStorageLocations(
          metadata.metadataFileLocation(),
          IcebergTableLocationResolver.extractStorageLocations(metadata));
    }
    return loadTableResponse;
  }

  /**
   * Commits an already built table change and reloads the table metadata.
   *
   * <p>This method does not establish an impersonation context for the earlier table load or
   * transaction construction. Callers that require Kerberos impersonation must build changes inside
   * {@link #buildAndUpdateTable(Function)} on the proxied wrapper instead of building them with
   * {@link #getCatalog()} before calling this method.
   *
   * @param icebergTableChange the table change to commit
   * @return the response after committing the table change
   */
  public LoadTableResponse updateTable(IcebergTableChange icebergTableChange) {
    Transaction transaction = icebergTableChange.getTransaction();
    try {
      validateSchema(transaction);
      transaction.commitTransaction();
    } finally {
      // A load during the commit can cache old metadata, even if the commit ultimately fails.
      getMetadataCache().invalidate(icebergTableChange.getTableIdentifier());
    }
    return loadTable(icebergTableChange.getTableIdentifier());
  }

  /**
   * Builds an {@link IcebergTableChange} and commits it within a single proxied call. When this
   * wrapper is behind the {@link KerberosAwareIcebergCatalogProxy}, the entire operation, including
   * the metadata.json read triggered by {@code loadTable()} inside the builder, runs under the
   * impersonated user's UGI context.
   *
   * <p>The catalog passed to the builder is the same underlying instance returned by {@link
   * #getCatalog()}; it is not itself proxied. The builder must execute inside this wrapper method
   * so that table loading and transaction construction remain within the proxy's Kerberos boundary.
   * Moving the builder call outside this method would bypass impersonation even when using the same
   * catalog.
   *
   * @param builder a function that uses the underlying catalog to build an {@link
   *     IcebergTableChange}
   * @return the response after committing the table change
   */
  public LoadTableResponse buildAndUpdateTable(Function<Catalog, IcebergTableChange> builder) {
    try {
      return updateTable(builder.apply(getCatalog()));
    } catch (IllegalStateException e) {
      // Safety net: UpdateSchema.commit runs Schema.checkCompatibility. Prefer validating apply()
      // with validateSchema before commit (IcebergCatalogWrapperHelper); map stragglers to 400.
      throw new BadRequestException("%s", e.getMessage());
    }
  }

  public LoadViewResponse createView(Namespace namespace, CreateViewRequest request) {
    request.validate();
    validateTableLocation(request.location());
    validateStorageProperties(request.properties());
    validateInheritedLocation(namespace, request.location());
    return CatalogHandlers.createView(getViewCatalog(), namespace, request);
  }

  public LoadViewResponse registerView(Namespace namespace, RegisterViewRequest request) {
    request.validate();
    validateTableLocation(request.metadataLocation());
    try {
      if (hasRemoteWarehouse() || S3FileIO.class.getName().equals(fileIOImpl())) {
        ViewMetadata metadata = loadViewMetadataFromLocation(request.metadataLocation());
        validateTableLocation(metadata.location());
        validateStorageProperties(metadata.properties());
      }
      return CatalogHandlers.registerView(getViewCatalog(), namespace, request);
    } catch (NotFoundException e) {
      // As in registerTable: the metadata location comes from the request.
      throw new BadRequestException(
          "Cannot register view %s: metadata location %s does not exist",
          request.name(), request.metadataLocation());
    }
  }

  public LoadViewResponse updateView(TableIdentifier viewIdentifier, UpdateTableRequest request) {
    request.validate();
    validateStorageUpdates(request);
    return CatalogHandlers.updateView(getViewCatalog(), viewIdentifier, request);
  }

  /**
   * Loads a view response from one metadata snapshot.
   *
   * @param viewIdentifier the view to load
   * @return the view metadata and its location
   * @throws NoSuchViewException if the view does not exist or disappears during loading
   */
  public LoadViewResponse loadView(TableIdentifier viewIdentifier) {
    View view = getViewCatalog().loadView(viewIdentifier);
    Preconditions.checkState(
        view instanceof BaseView, "Cannot wrap catalog that does not produce BaseView");
    ViewMetadata metadata = ((BaseView) view).operations().current();
    if (metadata == null) {
      throw new NoSuchViewException("View does not exist: %s", viewIdentifier);
    }
    // CatalogHandlers' private viewResponse helper assumes non-null metadata. A native rename
    // can remove the view after loadView's existence check, so build the same response from the
    // checked snapshot rather than loading it again through the handler.
    return ImmutableLoadViewResponse.builder()
        .metadata(metadata)
        .metadataLocation(metadata.metadataFileLocation())
        .build();
  }

  public void dropView(TableIdentifier viewIdentifier) {
    CatalogHandlers.dropView(getViewCatalog(), viewIdentifier);
  }

  public void renameView(RenameTableRequest request) {
    request.validate();
    CatalogHandlers.renameView(getViewCatalog(), request);
  }

  public boolean viewExists(TableIdentifier viewIdentifier) {
    return getViewCatalog().viewExists(viewIdentifier);
  }

  public ListTablesResponse listView(Namespace namespace) {
    return CatalogHandlers.listViews(getViewCatalog(), namespace);
  }

  public boolean supportsViewOperations() {
    Catalog loadedCatalog = getCatalog();
    if (!(loadedCatalog instanceof ViewCatalog)) {
      return false;
    }

    // JDBC catalog only supports view operations from v1 schema version
    if (loadedCatalog instanceof JdbcCatalogWithMetadataLocationSupport) {
      JdbcCatalogWithMetadataLocationSupport jdbcCatalog =
          (JdbcCatalogWithMetadataLocationSupport) loadedCatalog;
      return jdbcCatalog.supportsViewsWithSchemaVersion();
    }

    return true;
  }

  @Override
  public void close() throws Exception {
    Catalog loadedCatalog = catalog;
    if (loadedCatalog != null) {
      LOG.info("Closing IcebergCatalogWrapper for catalog: {}", loadedCatalog.name());
    } else {
      LOG.info("Closing IcebergCatalogWrapper before catalog is initialized");
    }
    boolean internedMemoryCatalog =
        catalogBackend == IcebergCatalogBackend.MEMORY
            && icebergConfig.getAllConfig().containsKey(IcebergConstants.CATALOG_UUID);
    if (!internedMemoryCatalog && loadedCatalog instanceof AutoCloseable) {
      // JdbcCatalog and ClosableHiveCatalog implement AutoCloseable and will handle their own
      // cleanup
      ((AutoCloseable) loadedCatalog).close();
    }
    TableMetadataCache cache = metadataCache;
    if (cache != null) {
      cache.close();
    }
  }

  public boolean isRESTCatalog() {
    return getCatalog() instanceof RESTCatalog;
  }

  @Getter
  @Setter
  public static final class IcebergTableChange {

    private TableIdentifier tableIdentifier;
    private Transaction transaction;

    public IcebergTableChange(TableIdentifier tableIdentifier, Transaction transaction) {
      this.tableIdentifier = tableIdentifier;
      this.transaction = transaction;
    }
  }

  @VisibleForTesting
  ViewMetadata loadViewMetadataFromLocation(String metadataLocation) {
    try (FileIO fileIO = CatalogUtil.loadFileIO(fileIOImpl(), fileIOProperties(), null)) {
      return ViewMetadataParser.read(fileIO.newInputFile(metadataLocation));
    }
  }

  private TableMetadataCache loadTableMetadataCache(IcebergConfig config, Catalog catalog) {
    String impl = config.get(IcebergConfig.TABLE_METADATA_CACHE_IMPL);
    if (StringUtils.isBlank(impl)) {
      return TableMetadataCache.DUMMY;
    }

    if (!(catalog instanceof SupportsMetadataLocation)) {
      LOG.warn(
          "Catalog '{}' does not support the table metadata cache, because the catalog impl does not "
              + "support get metadata location. The cache is disabled. Set '{}' to an empty string "
              + "(\"\") in the configuration before the next restart.",
          catalog.name(),
          IcebergConfig.TABLE_METADATA_CACHE_IMPL.getKey());
      return TableMetadataCache.DUMMY;
    }

    TableMetadataCache cache =
        ClassUtils.loadAndGetInstance(impl, Thread.currentThread().getContextClassLoader());
    int capacity = config.get(IcebergConfig.TABLE_METADATA_CACHE_CAPACITY);
    int expireMinutes = config.get(IcebergConfig.TABLE_METADATA_CACHE_EXPIRE_MINUTES);
    cache.initialize(
        capacity, expireMinutes, config.getAllConfig(), (SupportsMetadataLocation) catalog);
    LOG.info(
        "Load Iceberg table metadata cache for catalog: {}, impl:{}, capacity: {}, expire minutes: {}",
        catalog.name(),
        impl,
        capacity,
        expireMinutes);
    return cache;
  }

  /**
   * Rejects a table definition Iceberg would otherwise accept or fail on with a server error: a
   * format version that is not a number or not a defined version, and column types the format
   * version does not support.
   */
  @VisibleForTesting
  static void validateTableDefinition(CreateTableRequest request) {
    validateTableDefinition(request.schema(), request.properties());
  }

  @VisibleForTesting
  static void validateTableDefinition(
      @Nullable Schema schema, @Nullable Map<String, String> properties) {
    int formatVersion = formatVersion(properties);
    if (schema != null) {
      validateSchema(schema, formatVersion);
    }
  }

  /**
   * Validates create-table schema against the resolved format version, including catalog table
   * defaults merged with request properties.
   */
  protected final void validateCreateRequest(CreateTableRequest request) {
    Map<String, String> properties = Maps.newHashMap(tableDefaultProperties());
    properties.putAll(request.properties());
    validateTableDefinition(request.schema(), properties);
  }

  private static boolean isStagedCreate(UpdateTableRequest request) {
    return request != null
        && request.requirements() != null
        && request.requirements().stream()
            .anyMatch(UpdateRequirement.AssertTableDoesNotExist.class::isInstance);
  }

  /**
   * Validates schema / format-version compatibility for a staged-create {@link UpdateTableRequest}
   * (AssertTableDoesNotExist), where the table does not exist yet so {@link #validateSchemaUpdates}
   * cannot load a base.
   */
  protected static void validateStagedCreateUpdates(UpdateTableRequest request) {
    if (request == null || request.updates() == null) {
      return;
    }
    // Match CatalogHandlers.create / FederatedCatalogWrapper: resolve UpgradeFormatVersion first
    // so AddSchema order relative to the upgrade does not change the effective format version.
    int formatVersion =
        request.updates().stream()
            .filter(MetadataUpdate.UpgradeFormatVersion.class::isInstance)
            .map(update -> ((MetadataUpdate.UpgradeFormatVersion) update).formatVersion())
            .findFirst()
            .orElse(2);
    for (MetadataUpdate update : request.updates()) {
      if (update instanceof MetadataUpdate.AddSchema) {
        validateSchema(((MetadataUpdate.AddSchema) update).schema(), formatVersion);
      }
    }
  }

  private Map<String, String> tableDefaultProperties() {
    return PropertyUtil.propertiesWithPrefix(
        icebergConfig.getIcebergCatalogProperties(), CatalogProperties.TABLE_DEFAULT_PREFIX);
  }

  private static int formatVersion(@Nullable Map<String, String> properties) {
    // Iceberg TableMetadata defaults to format version 2 when the property is unset or blank.
    if (properties == null) {
      return 2;
    }
    String value = properties.get(TableProperties.FORMAT_VERSION);
    if (StringUtils.isBlank(value)) {
      return 2;
    }
    int formatVersion;
    try {
      formatVersion = Integer.parseInt(value.trim());
    } catch (NumberFormatException e) {
      throw new BadRequestException(
          "Invalid %s '%s': must be an integer", TableProperties.FORMAT_VERSION, value);
    }
    if (formatVersion < MIN_FORMAT_VERSION || formatVersion > MAX_FORMAT_VERSION) {
      throw new BadRequestException(
          "Unsupported %s %s: must be between %s and %s",
          TableProperties.FORMAT_VERSION, formatVersion, MIN_FORMAT_VERSION, MAX_FORMAT_VERSION);
    }
    return formatVersion;
  }

  /**
   * Runs {@link Schema#checkCompatibility} and maps failures to {@link BadRequestException}. Call
   * this on {@link org.apache.iceberg.UpdateSchema#apply()} results before {@code commit()} so
   * builders do not rely on catching {@link IllegalStateException}.
   */
  public static void validateSchema(Schema schema, int formatVersion) {
    try {
      Schema.checkCompatibility(schema, formatVersion);
    } catch (IllegalStateException | IllegalArgumentException e) {
      throw new BadRequestException("%s", e.getMessage());
    }
  }

  private static void validateSchema(Transaction transaction) {
    Table table = transaction.table();
    if (!(table instanceof HasTableOperations)) {
      return;
    }
    TableMetadata metadata = ((HasTableOperations) table).operations().current();
    validateSchema(metadata.schema(), metadata.formatVersion());
  }

  protected void validateSchemaUpdates(
      TableIdentifier tableIdentifier, UpdateTableRequest request) {
    if (request == null || request.updates() == null) {
      return;
    }
    boolean hasSchemaUpdate =
        request.updates().stream().anyMatch(MetadataUpdate.AddSchema.class::isInstance);
    boolean hasFormatUpgrade =
        request.updates().stream().anyMatch(MetadataUpdate.UpgradeFormatVersion.class::isInstance);
    if (!hasSchemaUpdate && !hasFormatUpgrade) {
      return;
    }
    Table table = getCatalog().loadTable(tableIdentifier);
    if (!(table instanceof HasTableOperations)) {
      return;
    }
    TableMetadata base = ((HasTableOperations) table).operations().current();
    // Replay format/schema updates on a builder so checkCompatibility uses the same format version
    // Iceberg would see at each step (upgrade-before-add succeeds; reverse order fails like
    // commit).
    TableMetadata.Builder builder = TableMetadata.buildFrom(base);
    try {
      for (MetadataUpdate update : request.updates()) {
        if (update instanceof MetadataUpdate.UpgradeFormatVersion
            || update instanceof MetadataUpdate.AddSchema) {
          update.applyTo(builder);
        }
      }
      if (hasFormatUpgrade && !hasSchemaUpdate) {
        TableMetadata pending = builder.build();
        validateSchema(pending.schema(), pending.formatVersion());
      }
    } catch (IllegalStateException | IllegalArgumentException e) {
      throw new BadRequestException("%s", e.getMessage());
    }
  }

  private void validateTableLocation(@Nullable String location) {
    if (location == null) {
      return;
    }
    if (hasRemoteWarehouse() && isLocalLocation(location)) {
      throw new BadRequestException(
          "Invalid storage location '%s': a catalog with a remote warehouse cannot access the"
              + " server's local filesystem",
          location);
    }
    if (!S3FileIO.class.getName().equals(fileIOImpl())) {
      return;
    }
    String[] parts = location.split("://", 2);
    if (parts.length != 2
        || !Set.of("s3", "s3a", "s3n").contains(parts[0])
        || parts[1].split("/", 2)[0].isBlank()) {
      throw new BadRequestException(
          "Invalid table location '%s': this catalog requires an S3 location", location);
    }
  }

  private void validateStorageProperties(@Nullable Map<String, String> properties) {
    if (properties != null) {
      validateTableLocation(properties.get(TableProperties.WRITE_METADATA_LOCATION));
      validateTableLocation(properties.get(TableProperties.WRITE_DATA_LOCATION));
    }
  }

  private void validateStorageUpdates(UpdateTableRequest request) {
    for (MetadataUpdate update : request.updates()) {
      if (update instanceof MetadataUpdate.SetLocation) {
        validateTableLocation(((MetadataUpdate.SetLocation) update).location());
      } else if (update instanceof MetadataUpdate.SetProperties) {
        validateStorageProperties(((MetadataUpdate.SetProperties) update).updated());
      }
    }
  }

  private void validateInheritedLocation(Namespace namespace, @Nullable String location) {
    if (location == null && hasRemoteWarehouse()) {
      // Existing namespaces may already have a local location. Check it before an implicit
      // create uses it, as well as rejecting new local namespace locations.
      SupportsNamespaces namespaceCatalog = getNamespaceCatalog();
      if (namespaceCatalog != null) {
        validateTableLocation(
            namespaceCatalog.loadNamespaceMetadata(namespace).get(IcebergConstants.LOCATION));
      }
    }
  }

  private boolean hasRemoteWarehouse() {
    String warehouse = icebergConfig.get(IcebergConfig.CATALOG_WAREHOUSE);
    return StringUtils.isNotBlank(warehouse) && !isLocalLocation(warehouse);
  }

  private static boolean isLocalLocation(String location) {
    if (StringUtils.isBlank(location)) {
      return true;
    }
    // Use Hadoop's path parsing, matching ResolvingFileIO's local fallback. This also handles
    // file:/ paths and paths without a scheme, rather than checking only the file:// prefix.
    String scheme = new Path(location).toUri().getScheme();
    return scheme == null || "file".equalsIgnoreCase(scheme);
  }

  /**
   * Rejects set-default-spec and set-default-sort-order updates naming an id the table does not
   * have; Iceberg applies them unchecked and then fails with a NullPointerException.
   */
  private void validateDefaultSpecAndSortOrder(
      TableIdentifier tableIdentifier, UpdateTableRequest request) {
    if (request == null || request.updates() == null) {
      return;
    }
    Set<Integer> specIds = new HashSet<>();
    Set<Integer> sortOrderIds = new HashSet<>();
    boolean addsSortOrder = false;
    for (MetadataUpdate update : request.updates()) {
      if (update instanceof MetadataUpdate.SetDefaultPartitionSpec) {
        specIds.add(((MetadataUpdate.SetDefaultPartitionSpec) update).specId());
      } else if (update instanceof MetadataUpdate.SetDefaultSortOrder) {
        sortOrderIds.add(((MetadataUpdate.SetDefaultSortOrder) update).sortOrderId());
      } else if (update instanceof MetadataUpdate.AddSortOrder) {
        addsSortOrder = true;
      }
    }
    // -1 means "the spec or sort order added last in this request".
    specIds.remove(-1);
    sortOrderIds.remove(-1);
    if (specIds.isEmpty() && sortOrderIds.isEmpty()) {
      return;
    }
    for (MetadataUpdate update : request.updates()) {
      if (update instanceof MetadataUpdate.AddPartitionSpec) {
        specIds.remove(((MetadataUpdate.AddPartitionSpec) update).spec().specId());
      }
    }
    Table table;
    try {
      table = getCatalog().loadTable(tableIdentifier);
    } catch (NoSuchTableException e) {
      // A create-table transaction commits to a table that does not exist yet; Iceberg checks its
      // requirements itself.
      return;
    }
    for (Integer id : specIds) {
      if (!table.specs().containsKey(id)) {
        throw new BadRequestException(
            "Cannot set default partition spec to %s: the table has no spec with that id", id);
      }
    }
    // A sort order added in the same request gets its id when it is applied, so only ids the
    // table already has can be checked here.
    if (!addsSortOrder) {
      for (Integer id : sortOrderIds) {
        if (!table.sortOrders().containsKey(id)) {
          throw new BadRequestException(
              "Cannot set default sort order to %s: the table has no sort order with that id", id);
        }
      }
    }
  }

  @VisibleForTesting
  void validateNamespaceProperties(@Nullable Map<String, String> properties) {
    if (properties == null) {
      return;
    }
    validateTableLocation(properties.get(IcebergConstants.LOCATION));
    if (getCatalog() instanceof JdbcCatalog) {
      properties.forEach(
          (key, value) ->
              Preconditions.checkArgument(
                  value == null
                      || value.codePointCount(0, value.length())
                          <= MAX_JDBC_NAMESPACE_PROPERTY_VALUE_LENGTH,
                  "Namespace property '%s' exceeds the JDBC catalog limit of %s characters",
                  key,
                  MAX_JDBC_NAMESPACE_PROPERTY_VALUE_LENGTH));
    }
  }

  /**
   * Same gate as Iceberg {@code TableMetadataParser.read} → {@code Codec.fromFileName}: reject
   * directory / non-metadata paths before reading. Iceberg itself requires the path to contain
   * {@code .metadata.json} (including {@code .metadata.json.gz}); any metadata file Iceberg can
   * load already passes this check, so this is not stricter than Iceberg and does not break
   * existing registered tables. Do not catch {@link IllegalArgumentException} around {@code read()}
   * — corrupt content / {@code fromJson} validation must not be mislabeled as a bad
   * metadata-location.
   */
  private static void requireMetadataFileName(String metadataLocation) {
    if (metadataLocation == null) {
      throw new BadRequestException(
          "Metadata location %s is not a valid metadata file", metadataLocation);
    }
    try {
      TableMetadataParser.Codec.fromFileName(metadataLocation);
    } catch (IllegalArgumentException e) {
      LOG.info("Metadata location is not a valid metadata file: {}", metadataLocation, e);
      throw new BadRequestException(
          "Metadata location %s is not a valid metadata file", metadataLocation);
    }
  }
}
