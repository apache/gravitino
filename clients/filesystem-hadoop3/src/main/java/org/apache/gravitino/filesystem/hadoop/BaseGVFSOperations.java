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
package org.apache.gravitino.filesystem.hadoop;

import static org.apache.gravitino.catalog.hadoop.fs.Constants.CONFIG_RESOURCES;
import static org.apache.gravitino.catalog.hadoop.fs.HDFSFileSystemProvider.SCHEME_HDFS;
import static org.apache.gravitino.file.Fileset.PROPERTY_DEFAULT_LOCATION_NAME;
import static org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_CURRENT_LOCATION_NAME;
import static org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_FILESET_METADATA_CACHE_ENABLE;
import static org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_FILESET_METADATA_CACHE_ENABLE_DEFAULT;
import static org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_PATH_CONFIG_PREFIX;
import static org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystemUtils.extractIdentifier;
import static org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystemUtils.extractNonDefaultConfig;
import static org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystemUtils.getSubPathFromGvfsPath;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Scheduler;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.collect.Streams;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Schema;
import org.apache.gravitino.audit.CallerContext;
import org.apache.gravitino.audit.FilesetAuditConstants;
import org.apache.gravitino.audit.FilesetDataOperation;
import org.apache.gravitino.audit.InternalClientType;
import org.apache.gravitino.catalog.hadoop.fs.FileSystemProvider;
import org.apache.gravitino.catalog.hadoop.fs.GravitinoFileSystemCredentialsProvider;
import org.apache.gravitino.catalog.hadoop.fs.HDFSFileSystemProxy;
import org.apache.gravitino.catalog.hadoop.fs.SupportsCredentialVending;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.SupportsCredentials;
import org.apache.gravitino.exceptions.CatalogNotInUseException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchFilesetException;
import org.apache.gravitino.exceptions.NoSuchLocationNameException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.RESTException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.file.FilesetCatalog;
import org.apache.gravitino.secret.SupportsSecrets;
import org.apache.gravitino.storage.AzureProperties;
import org.apache.gravitino.storage.OSSProperties;
import org.apache.gravitino.storage.S3Properties;
import org.apache.gravitino.utils.FilesetUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.Credentials;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.TokenIdentifier;
import org.apache.hadoop.security.token.delegation.AbstractDelegationTokenIdentifier;
import org.apache.hadoop.util.Progressable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class for Gravitino Virtual File System operations.
 *
 * <p>This class provides the core functionality for interacting with the Gravitino Virtual File
 * System, including operations for file manipulation, directory management, and credential
 * handling. It handles the mapping between virtual paths in the Gravitino namespace and actual file
 * paths in underlying storage systems.
 *
 * <p>Implementations of this class should provide the specific behaviors for each file system
 * operation.
 */
public abstract class BaseGVFSOperations implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(BaseGVFSOperations.class);

  // Like the server, up to 1000 merged properties keep their resolved HDFS login settings.
  private static final int HDFS_LOGIN_SETTINGS_CACHE_MAX_SIZE = 1000;

  /** Placeholder returned for masked hidden properties in REST responses. */
  private static final String MASKED_PROPERTY_VALUE = "******";

  private static final String SLASH = "/";
  private static final Set<String> CATALOG_NECESSARY_PROPERTIES_TO_KEEP =
      Sets.newHashSet(
          OSSProperties.GRAVITINO_OSS_ENDPOINT,
          OSSProperties.GRAVITINO_OSS_REGION,
          S3Properties.GRAVITINO_S3_ENDPOINT,
          S3Properties.GRAVITINO_S3_REGION,
          AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_NAME);

  private final String metalakeName;

  private final boolean enableFilesetMetadataCache;

  // Lazy initialization of FilesetCatalogCache, see getFilesetMetadataCache() for details.
  private volatile Optional<FilesetMetadataCache> filesetMetadataCache;
  private final Object filesetMetadataCacheLock = new Object();

  // Lazy initialization of GravitinoClient, see getGravitinoClient() for details.
  private volatile GravitinoClient gravitinoClient;

  private final Configuration conf;

  private final Cache<FileSystemCacheKey, FileSystem> fileSystemCache;

  // Resolving the HDFS login settings parses the config.resources files, so the settings are
  // cached by the whole merged properties and expire like the file systems. The keys may hold
  // secrets, so expired ones are removed on a schedule, timed by the same cleaner as the file
  // system cache.
  private final Cache<Map<String, String>, HdfsLogin> hdfsLoginSettingsCache;

  // Concurrent misses for the same properties share one in-flight resolution so an older read
  // cannot finish later and overwrite newer cached settings.
  @VisibleForTesting
  final ConcurrentMap<Map<String, String>, CompletableFuture<HdfsLogin>>
      inFlightHdfsLoginResolutions = new ConcurrentHashMap<>();

  private final ScheduledThreadPoolExecutor cacheCleaner =
      new ScheduledThreadPoolExecutor(1, newDaemonThreadFactory("gvfs-filesystem-cache-cleaner"));

  // Guards state transitions between close() and FileSystem creation/tracking.
  private final Object closeLock = new Object();

  // Set by close(). Lookups that observe it reject or clean up late state.
  private volatile boolean closed;

  /**
   * Tracks all {@link FileSystem} instances ever created by this operations instance, including
   * those already evicted from {@link #fileSystemCache}, so that {@link #close()} can close them
   * all at GVFS shutdown. See <a
   * href="https://github.com/apache/gravitino/issues/11303">#11303</a>.
   */
  private final Set<FileSystem> allCreatedFileSystems =
      Collections.newSetFromMap(new ConcurrentHashMap<>());

  private final Map<String, FileSystemProvider> fileSystemProvidersMap;

  private final String currentLocationEnvVar;

  @Nullable private final String currentLocationName;

  private final long defaultBlockSize;

  private final boolean enableCredentialVending;

  private final boolean autoCreateLocation;

  // The operation scope this instance has open on the current thread, if any. Each instance keeps
  // its own, so an instance called inside another instance's operation still shares its loads. The
  // value is removed when the outermost scope closes, so no value outlives an operation.
  @SuppressWarnings("ThreadLocalUsage")
  private final ThreadLocal<OperationScope> currentScope = new ThreadLocal<>();

  /**
   * A key class for caching FileSystem instances based on scheme, authority, and user. For HDFS,
   * the authority also carries the encoded login settings and {@code config.resources} paths of the
   * properties, see {@link HDFSFileSystemProxy#loginSettingsToAuthority}.
   */
  public static class FileSystemCacheKey {
    private final String scheme;
    private final String authority;
    private final UserGroupInformation ugi;

    /**
     * Constructor for FileSystemCacheKey.
     *
     * @param scheme the scheme of the filesystem
     * @param authority the authority of the filesystem
     * @param ugi the user group information
     */
    FileSystemCacheKey(String scheme, String authority, UserGroupInformation ugi) {
      this.scheme = scheme;
      this.authority = authority;
      this.ugi = ugi;
    }

    /**
     * Get the scheme of the filesystem.
     *
     * @return the scheme
     */
    public String scheme() {
      return scheme;
    }

    /**
     * Get the authority of the filesystem.
     *
     * @return the authority
     */
    public String authority() {
      return authority;
    }

    /**
     * Get the UserGroupInformation
     *
     * @return the UserGroupInformation
     */
    public UserGroupInformation ugi() {
      return ugi;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof FileSystemCacheKey)) return false;
      FileSystemCacheKey that = (FileSystemCacheKey) o;
      return Objects.equals(scheme, that.scheme)
          && Objects.equals(authority, that.authority)
          && Objects.equals(ugi, that.ugi);
    }

    @Override
    public int hashCode() {
      return Objects.hash(scheme, authority, ugi);
    }
  }

  /**
   * The login settings of HDFS properties and the Hadoop configuration they were resolved from,
   * which at most one file system logs in with, or null for settings found in the cache.
   */
  @VisibleForTesting
  static class HdfsLogin {
    @Nullable final Configuration configuration;
    final Map<String, String> settings;
    // The settings serialized once, to build the authority of a cache key on every lookup.
    final String encodedSettings;
    // Ensures concurrent callers that share one resolution never hand the same mutable
    // Configuration instance to two concurrent FileSystem creations.
    private final AtomicBoolean configurationTaken = new AtomicBoolean();

    HdfsLogin(@Nullable Configuration configuration, Map<String, String> settings) {
      this.configuration = configuration;
      this.settings = settings;
      this.encodedSettings = HDFSFileSystemProxy.encodeLoginSettings(settings);
    }

    @Nullable
    Configuration takeConfiguration() {
      return configuration != null && configurationTaken.compareAndSet(false, true)
          ? configuration
          : null;
    }
  }

  // Logs in with the Hadoop configuration that the settings in its cache key were resolved from,
  // instead of reading the config.resources files again.
  private static final class CheckedLoginHDFSFileSystemProxy extends HDFSFileSystemProxy {
    CheckedLoginHDFSFileSystemProxy(
        Path path, Map<String, String> config, Configuration hadoopConf) {
      super();
      initFileSystem(path, config, hadoopConf);
    }
  }

  /**
   * Constructs a new {@link BaseGVFSOperations} with the given {@link Configuration}.
   *
   * @param configuration the configuration
   */
  protected BaseGVFSOperations(Configuration configuration) {
    this.metalakeName =
        configuration.get(GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_CLIENT_METALAKE_KEY);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(metalakeName),
        "'%s' is not set in the configuration",
        GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_CLIENT_METALAKE_KEY);

    this.enableFilesetMetadataCache =
        configuration.getBoolean(
            FS_GRAVITINO_FILESET_METADATA_CACHE_ENABLE,
            FS_GRAVITINO_FILESET_METADATA_CACHE_ENABLE_DEFAULT);

    this.fileSystemCache = newFileSystemCache(configuration);
    this.hdfsLoginSettingsCache =
        Caffeine.newBuilder()
            .maximumSize(HDFS_LOGIN_SETTINGS_CACHE_MAX_SIZE)
            .expireAfterAccess(evictionMillsAfterAccess(configuration), TimeUnit.MILLISECONDS)
            // Scheduler.systemScheduler() schedules nothing on Java 8.
            .scheduler(Scheduler.forScheduledExecutorService(cacheCleaner))
            .build();

    this.fileSystemProvidersMap = ImmutableMap.copyOf(getFileSystemProviders());

    this.currentLocationEnvVar =
        configuration.get(
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_CURRENT_LOCATION_NAME_ENV_VAR,
            GravitinoVirtualFileSystemConfiguration
                .FS_GRAVITINO_CURRENT_LOCATION_NAME_ENV_VAR_DEFAULT);
    this.currentLocationName = initCurrentLocationName(configuration);

    this.defaultBlockSize =
        configuration.getLong(
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_BLOCK_SIZE,
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_BLOCK_SIZE_DEFAULT);

    this.enableCredentialVending =
        configuration.getBoolean(
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_ENABLE_CREDENTIAL_VENDING,
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_ENABLE_CREDENTIAL_VENDING_DEFAULT);

    this.autoCreateLocation =
        configuration.getBoolean(
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_AUTO_CREATE_LOCATION,
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_AUTO_CREATE_LOCATION_DEFAULT);

    this.conf = configuration;
  }

  /**
   * Lazy initialization of FilesetMetadataCache, see getFilesetMetadataCache() for details.
   *
   * @return the FilesetMetadataCache.
   */
  @VisibleForTesting
  protected Optional<FilesetMetadataCache> getFilesetMetadataCache() {
    if (filesetMetadataCache == null) {
      synchronized (filesetMetadataCacheLock) {
        if (filesetMetadataCache == null) {
          this.filesetMetadataCache =
              enableFilesetMetadataCache
                  ? Optional.of(new FilesetMetadataCache(getGravitinoClient()))
                  : Optional.empty();
        }
      }
    }
    return filesetMetadataCache;
  }

  @Override
  public void close() throws IOException {
    List<FileSystem> fileSystemsToClose;
    synchronized (closeLock) {
      closed = true;
      fileSystemsToClose = Lists.newArrayList(allCreatedFileSystems);
      allCreatedFileSystems.clear();
    }
    try {
      // The keys hold merged properties, which may carry secrets. Cleared before the file systems
      // are closed, so that a failure there does not skip it.
      hdfsLoginSettingsCache.invalidateAll();

      // Invalidate cache after draining allCreatedFileSystems under closeLock so the removal
      // listener cannot observe them and double-close them.
      fileSystemCache.invalidateAll();

      Throwable firstFailure = null;
      for (FileSystem fileSystem : fileSystemsToClose) {
        try {
          fileSystem.close();
        } catch (IOException e) {
          LOG.warn("Failed to close FileSystem during GVFS shutdown: {}", fileSystem, e);
        } catch (Throwable t) {
          if (firstFailure == null) {
            firstFailure = t;
          } else if (firstFailure != t) {
            firstFailure.addSuppressed(t);
          }
        }
      }
      if (firstFailure instanceof RuntimeException) {
        throw (RuntimeException) firstFailure;
      }
      if (firstFailure instanceof Error) {
        throw (Error) firstFailure;
      }
    } finally {
      try {
        try {
          if (filesetMetadataCache != null && filesetMetadataCache.isPresent()) {
            filesetMetadataCache.get().close();
          }
        } catch (Exception e) {
          // ignore
        }

        // Close the GravitinoClient if it was initialized
        try {
          if (gravitinoClient != null) {
            gravitinoClient.close();
          }
        } catch (Exception e) {
          // ignore
        }
      } finally {
        cacheCleaner.shutdownNow();
      }
    }
  }

  /**
   * Open a file for reading. Same as {@link FileSystem#open(Path, int)}.
   *
   * @param gvfsPath the virtual path of the file.
   * @param bufferSize the buffer size.
   * @return the input stream.
   * @throws IOException if an I/O error occurs.
   */
  public abstract FSDataInputStream open(Path gvfsPath, int bufferSize) throws IOException;

  /**
   * Set the working directory. Same as {@link FileSystem#setWorkingDirectory(Path)}.
   *
   * @param gvfsDir the new working directory.
   * @throws FileNotFoundException if the fileset path is not found.
   */
  public abstract void setWorkingDirectory(Path gvfsDir) throws FileNotFoundException;

  /**
   * Create a file. Same as {@link FileSystem#create(Path, FsPermission, boolean, int, short, long,
   * Progressable)}.
   *
   * @param gvfsPath the virtual path of the file.
   * @param permission the permission.
   * @param overwrite whether to overwrite the file if it exists.
   * @param bufferSize the buffer size.
   * @param replication the replication factor.
   * @param blockSize the block size.
   * @param progress the progressable.
   * @return the output stream.
   * @throws IOException if an I/O error occurs.
   */
  public abstract FSDataOutputStream create(
      Path gvfsPath,
      FsPermission permission,
      boolean overwrite,
      int bufferSize,
      short replication,
      long blockSize,
      Progressable progress)
      throws IOException;

  /**
   * Append to an existing file. Same as {@link FileSystem#append(Path, int, Progressable)}.
   *
   * @param gvfsPath the virtual path of the file.
   * @param bufferSize the buffer size.
   * @param progress the progressable.
   * @return the output stream.
   * @throws IOException if an I/O error occurs.
   */
  public abstract FSDataOutputStream append(Path gvfsPath, int bufferSize, Progressable progress)
      throws IOException;

  /**
   * Rename a file. Same as {@link FileSystem#rename(Path, Path)}.
   *
   * @param srcGvfsPath the virtual source path.
   * @param dstGvfsPath the virtual destination path.
   * @return true if the rename is successful.
   * @throws IOException if an I/O error occurs.
   */
  public abstract boolean rename(Path srcGvfsPath, Path dstGvfsPath) throws IOException;

  /**
   * Delete a file or directory. Same as {@link FileSystem#delete(Path, boolean)}.
   *
   * @param gvfsPath the virtual path of the file or directory.
   * @param recursive whether to delete the directory recursively.
   * @return true if the deletion is successful.
   * @throws IOException if an I/O error occurs.
   */
  public abstract boolean delete(Path gvfsPath, boolean recursive) throws IOException;

  /**
   * Get the file status. Same as {@link FileSystem#getFileStatus(Path)}.
   *
   * @param gvfsPath the virtual path of the file.
   * @return the file status.
   * @throws IOException if an I/O error occurs.
   */
  public abstract FileStatus getFileStatus(Path gvfsPath) throws IOException;

  /**
   * List the statuses of the files/directories in the given path. Same as {@link
   * FileSystem#listStatus(Path)}.
   *
   * @param gvfsPath the virtual path of the directory.
   * @return the array of file statuses.
   * @throws IOException if an I/O error occurs.
   */
  public abstract FileStatus[] listStatus(Path gvfsPath) throws IOException;

  /**
   * Make the given file and all non-existent parents directories. Same as {@link
   * FileSystem#mkdirs(Path, FsPermission)}.
   *
   * @param gvfsPath the virtual path of the directory.
   * @param permission the permission.
   * @return true if the directory creation is successful.
   * @throws IOException if an I/O error occurs.
   */
  public abstract boolean mkdirs(Path gvfsPath, FsPermission permission) throws IOException;

  /**
   * Get the default replication factor for the file. Same as {@link
   * FileSystem#getDefaultReplication(Path)}.
   *
   * @param gvfsPath the virtual path of the file.
   * @return the default replication factor.
   */
  public abstract short getDefaultReplication(Path gvfsPath);

  /**
   * Get the default block size for the file. Same as {@link FileSystem#getDefaultBlockSize(Path)}.
   *
   * @param gvfsPath the virtual path of the file.
   * @return the default block size.
   */
  public abstract long getDefaultBlockSize(Path gvfsPath);

  /**
   * Add delegation tokens to the credentials. Same as {@link FileSystem#addDelegationTokens(String,
   * Credentials)}.
   *
   * @param renewer the renewer.
   * @param credentials the credentials.
   * @return the array of tokens.
   */
  public abstract Token<?>[] addDelegationTokens(String renewer, Credentials credentials);

  /**
   * Add delegation tokens for all file systems in the cache and for the filesets listed in {@link
   * GravitinoVirtualFileSystemConfiguration#FS_GRAVITINO_KERBEROS_ACCESS_FILESETS}. Token requests
   * carry no path, so filesets outside {@code fs.defaultFS} must be listed there.
   *
   * <p>Only tokens owned by the current user are added. A fileset configured with its own Kerberos
   * principal is accessed as that principal, and its token must not be handed to the caller's job.
   *
   * @param renewer the renewer.
   * @param credentials the credentials.
   * @return the array of tokens.
   */
  protected Token<?>[] addDelegationTokensForAllFS(
      String renewer, @Nullable Credentials credentials) {
    // Hadoop accepts null credentials and returns the new tokens only.
    if (credentials == null) {
      credentials = new Credentials();
    }

    String currentUser;
    try {
      currentUser = UserGroupInformation.getCurrentUser().getShortUserName();
    } catch (IOException e) {
      LOG.warn("Failed to get the current user, skipping delegation tokens", e);
      return new Token<?>[0];
    }

    List<Token<?>> tokenList = Lists.newArrayList();
    for (FileSystem fileSystem : fileSystemCache.asMap().values()) {
      addDelegationTokens(fileSystem, renewer, credentials, currentUser, tokenList);
    }
    for (String path :
        conf.getTrimmedStrings(
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_KERBEROS_ACCESS_FILESETS)) {
      FileSystem fileSystem;
      try {
        // Token collection must not write, so the fileset location is never created here.
        fileSystem =
            getActualFileSystemByLocationName(
                extractIdentifier(metalakeName, path), currentLocationName(), false);
      } catch (Exception e) {
        // Never fail token collection: an unresolvable fileset simply yields no token.
        LOG.warn("Failed to resolve {} while collecting delegation tokens", path, e);
        continue;
      }
      // Collect right after resolving, as the bounded cache may already have evicted it.
      addDelegationTokens(fileSystem, renewer, credentials, currentUser, tokenList);
    }
    return tokenList.toArray(new Token<?>[0]);
  }

  /**
   * Get the current location name. The subclass can override this method to provide a custom
   * location name.
   *
   * @return the current location name, or null if you want to use the default location.
   */
  @Nullable
  protected String currentLocationName() {
    return currentLocationName;
  }

  /**
   * Get the metalake name.
   *
   * @return the metalake name.
   */
  protected String metalakeName() {
    return metalakeName;
  }

  /**
   * Get the default block size.
   *
   * @return the default block size.
   */
  protected long defaultBlockSize() {
    return defaultBlockSize;
  }

  /**
   * Whether to enable credential vending.
   *
   * @return true if credential vending is enabled, false otherwise.
   */
  protected boolean enableCredentialVending() {
    return enableCredentialVending;
  }

  /**
   * Get the actual file path by the given virtual path and location name.
   *
   * @param gvfsPath the virtual path.
   * @param locationName the location name.
   * @param operation the fileset data operation.
   * @return the actual file path.
   * @throws FileNotFoundException if the fileset path is not found.
   */
  protected Path getActualFilePath(
      Path gvfsPath, String locationName, FilesetDataOperation operation)
      throws FileNotFoundException {
    NameIdentifier filesetIdent = extractIdentifier(metalakeName, gvfsPath.toString());
    String subPath = getSubPathFromGvfsPath(filesetIdent, gvfsPath.toString());
    NameIdentifier catalogIdent =
        NameIdentifier.of(filesetIdent.namespace().level(0), filesetIdent.namespace().level(1));
    String fileLocation;
    try {
      FilesetCatalog filesetCatalog = getFilesetCatalog(catalogIdent);
      setCallerContextForGetFileLocation(operation);
      fileLocation =
          filesetCatalog.getFileLocation(
              NameIdentifier.of(filesetIdent.namespace().level(2), filesetIdent.name()),
              subPath,
              locationName);
    } catch (NoSuchCatalogException | CatalogNotInUseException e) {
      String message = String.format("Cannot get fileset catalog by identifier: %s", catalogIdent);
      LOG.warn(message, e);
      throw (FileNotFoundException) new FileNotFoundException(message).initCause(e);

    } catch (NoSuchFilesetException e) {
      String message =
          String.format(
              "Cannot get fileset by fileset identifier: %s, sub_path %s", filesetIdent, subPath);
      LOG.warn(message, e);
      throw (FileNotFoundException) new FileNotFoundException(message).initCause(e);

    } catch (NoSuchLocationNameException e) {
      String message =
          String.format(
              "Location name not found by fileset identifier: %s, sub_path %s, location_name %s",
              filesetIdent, subPath, locationName);
      LOG.warn(message, e);
      throw (FileNotFoundException) new FileNotFoundException(message).initCause(e);
    }

    Path actualFilePath = new Path(fileLocation);
    URI uri = actualFilePath.toUri();
    String scheme = uri.getScheme();
    Preconditions.checkArgument(
        StringUtils.isNotBlank(scheme), "Scheme of the actual file location cannot be null.");
    return new Path(fileLocation);
  }

  /**
   * Shares the catalogs and filesets loaded from the server among the calls made until the scope is
   * closed. Only the outermost scope this instance opens on a thread takes effect, and closing it
   * removes the thread-local value.
   */
  final class OperationScope implements AutoCloseable {
    private final boolean outermost = currentScope.get() == null;
    private final Map<NameIdentifier, Catalog> catalogs = new HashMap<>();
    // Keyed by the catalog object a fileset was loaded from, so that a fileset loaded through an
    // overriding getFilesetCatalog is not reused for a load from another catalog.
    private final IdentityHashMap<FilesetCatalog, Map<NameIdentifier, Fileset>> filesets =
        new IdentityHashMap<>();

    private OperationScope() {
      if (outermost) {
        currentScope.set(this);
      }
    }

    @Override
    public void close() {
      if (outermost) {
        currentScope.remove();
      }
    }
  }

  /**
   * Opens a scope in which each catalog and fileset is loaded from the server at most once. Close
   * it when the operation completes.
   */
  OperationScope openOperationScope() {
    return new OperationScope();
  }

  private Catalog loadCatalog(NameIdentifier catalogIdent) {
    return getFilesetMetadataCache()
        .map(cache -> cache.getCatalog(catalogIdent))
        .orElseGet(
            () -> {
              OperationScope scope = currentScope.get();
              return scope == null
                  ? getGravitinoClient().loadCatalog(catalogIdent.name())
                  : scope.catalogs.computeIfAbsent(
                      catalogIdent, ident -> getGravitinoClient().loadCatalog(ident.name()));
            });
  }

  private Fileset loadFileset(NameIdentifier filesetIdent, FilesetCatalog filesetCatalog) {
    NameIdentifier ident =
        NameIdentifier.of(filesetIdent.namespace().level(2), filesetIdent.name());
    OperationScope scope = currentScope.get();
    return scope == null
        ? filesetCatalog.loadFileset(ident)
        : scope
            .filesets
            .computeIfAbsent(filesetCatalog, key -> new HashMap<>())
            .computeIfAbsent(filesetIdent, key -> filesetCatalog.loadFileset(ident));
  }

  private void createFilesetLocationIfNeed(
      NameIdentifier filesetIdent, FileSystem fs, Path filesetPath) {
    if (!autoCreateLocation) {
      return;
    }
    NameIdentifier catalogIdent =
        NameIdentifier.of(filesetIdent.namespace().level(0), filesetIdent.namespace().level(1));
    // If the server-side filesystem ops are disabled, the fileset directory may not exist. In such
    // case the operations like create, open, list files under this directory will fail. So we
    // need to check the existence of the fileset directory beforehand.
    Catalog filesetCatalog = (Catalog) getFilesetCatalog(catalogIdent);
    Map<String, String> catalogProperties =
        filesetCatalog != null ? filesetCatalog.properties() : null;
    boolean fsOpsDisabled =
        catalogProperties != null
            && catalogProperties
                .getOrDefault("disable-filesystem-ops", "false")
                .equalsIgnoreCase("true");
    if (fsOpsDisabled) {
      try {
        if (!fs.exists(filesetPath)) {
          fs.mkdirs(filesetPath);
          LOG.info(
              "Automatically created a directory for fileset path: {} when "
                  + "disable-filesystem-ops sets to true in the catalog properties.",
              filesetPath);
        }
      } catch (IOException e) {
        LOG.warn("Cannot create directory for fileset path: {}", filesetPath, e);
      }
    }
  }

  /**
   * Get the actual file system by the given virtual path.
   *
   * @param fileStatus the file status.
   * @param actualPrefix the actual prefix.
   * @param filesetPrefix the virtual prefix.
   * @return the file status with the converted path.
   */
  protected FileStatus convertFileStatusPathPrefix(
      FileStatus fileStatus, String actualPrefix, String filesetPrefix) {
    String filePath = fileStatus.getPath().toString();
    Preconditions.checkArgument(
        filePath.startsWith(actualPrefix),
        "Path %s doesn't start with prefix \"%s\".",
        filePath,
        actualPrefix);
    // if the storage location ends with "/",
    // we should truncate this to avoid replace issues.
    Path path =
        new Path(
            filePath.replaceFirst(
                actualPrefix.endsWith(SLASH) && !filesetPrefix.endsWith(SLASH)
                    ? actualPrefix.substring(0, actualPrefix.length() - 1)
                    : actualPrefix,
                filesetPrefix));
    fileStatus.setPath(path);

    return fileStatus;
  }

  /**
   * Get the virtual location by the given identifier.
   *
   * @param identifier the identifier.
   * @param withScheme whether to include the scheme.
   * @return the virtual location.
   */
  protected String getVirtualLocation(NameIdentifier identifier, boolean withScheme) {
    return String.format(
        "%s/%s/%s/%s",
        withScheme ? GravitinoVirtualFileSystemConfiguration.GVFS_FILESET_PREFIX : "",
        identifier.namespace().level(1),
        identifier.namespace().level(2),
        identifier.name());
  }

  /**
   * Get the actual file system corresponding to the given virtual path and location name.
   *
   * @param filesetPath the virtual path.
   * @param locationName the location name. null means the default location.
   * @return the actual file system.
   * @throws FileNotFoundException if the fileset path is not found.
   */
  protected FileSystem getActualFileSystem(Path filesetPath, String locationName)
      throws FileNotFoundException {
    NameIdentifier filesetIdent = extractIdentifier(metalakeName, filesetPath.toString());
    return getActualFileSystemByLocationName(filesetIdent, locationName);
  }

  /**
   * Get the fileset catalog by the catalog identifier from the cache or load it from the server if
   * the cache is disabled.
   *
   * @param catalogIdent the catalog identifier.
   * @return the fileset catalog.
   */
  protected FilesetCatalog getFilesetCatalog(NameIdentifier catalogIdent) {
    return getFilesetMetadataCache()
        .map(cache -> cache.getFilesetCatalog(catalogIdent))
        .orElseGet(() -> loadCatalog(catalogIdent).asFilesetCatalog());
  }

  /**
   * Get the fileset by the fileset identifier from the cache or load it from the server if the
   * cache is disabled.
   *
   * @param filesetIdent the fileset identifier.
   * @return the fileset.
   */
  protected Fileset getFileset(NameIdentifier filesetIdent) {
    return getFilesetMetadataCache()
        .map(cache -> cache.getFileset(filesetIdent))
        .orElseGet(
            () ->
                loadFileset(
                    filesetIdent,
                    getFilesetCatalog(
                        NameIdentifier.of(
                            filesetIdent.namespace().level(0),
                            filesetIdent.namespace().level(1)))));
  }

  /**
   * Get the schema by the schema identifier from the cache or load it from the server if the cache
   * is disabled.
   *
   * @param schemaIdent the schema identifier.
   * @return the schema.
   */
  protected Schema getSchema(NameIdentifier schemaIdent) {
    return getFilesetMetadataCache()
        .map(cache -> cache.getSchema(schemaIdent))
        .orElseGet(
            () -> {
              NameIdentifier catalogIdent =
                  NameIdentifier.of(
                      schemaIdent.namespace().level(0), schemaIdent.namespace().level(1));
              Catalog c = loadCatalog(catalogIdent);
              return c.asSchemas().loadSchema(schemaIdent.name());
            });
  }

  /**
   * Get the actual file system corresponding to the given fileset identifier and location name.
   *
   * @param filesetIdent the fileset identifier.
   * @param locationName the location name. null means the default location.
   * @return the actual file system.
   * @throws FileNotFoundException if the target location name is not found in the fileset.
   */
  protected FileSystem getActualFileSystemByLocationName(
      NameIdentifier filesetIdent, String locationName) throws FileNotFoundException {
    return getActualFileSystemByLocationName(filesetIdent, locationName, true);
  }

  private FileSystem getActualFileSystemByLocationName(
      NameIdentifier filesetIdent, String locationName, boolean createLocation)
      throws FileNotFoundException {
    NameIdentifier catalogIdent =
        NameIdentifier.of(filesetIdent.namespace().level(0), filesetIdent.namespace().level(1));
    try (OperationScope ignored = openOperationScope()) {
      Fileset fileset = getFileset(filesetIdent);
      String targetLocationName =
          locationName == null
              ? fileset.properties().get(PROPERTY_DEFAULT_LOCATION_NAME)
              : locationName;

      Preconditions.checkArgument(
          fileset.storageLocations().containsKey(targetLocationName),
          "Location name: %s is not found in fileset: %s.",
          targetLocationName,
          filesetIdent);

      Path targetLocation = new Path(fileset.storageLocations().get(targetLocationName));
      Map<String, String> allProperties = getAllProperties(filesetIdent);
      allProperties.putAll(
          FilesetUtil.getUserDefinedFileSystemConfigs(
              targetLocation.toUri(), allProperties, FS_GRAVITINO_PATH_CONFIG_PREFIX));

      if (enableCredentialVending()) {
        allProperties.putAll(
            getCredentialProperties(
                getFileSystemProviderByScheme(targetLocation.toUri().getScheme()),
                filesetIdent,
                locationName));
      }

      FileSystem actualFileSystem = getActualFileSystemByPath(targetLocation, allProperties);
      if (createLocation) {
        createFilesetLocationIfNeed(filesetIdent, actualFileSystem, targetLocation);
      }
      return actualFileSystem;
    } catch (RuntimeException e) {
      Throwable cause = e.getCause();
      if (cause instanceof NoSuchCatalogException || cause instanceof CatalogNotInUseException) {
        String message =
            String.format("Cannot get fileset catalog by identifier: %s", catalogIdent);
        LOG.warn(message, e);
        throw (FileNotFoundException) new FileNotFoundException(message).initCause(e);
      }

      if (cause instanceof NoSuchFilesetException) {
        String message =
            String.format("Cannot get fileset by fileset identifier: %s", filesetIdent);
        LOG.warn(message, e);
        throw (FileNotFoundException) new FileNotFoundException(message).initCause(e);
      }

      if (cause instanceof NoSuchLocationNameException) {
        String message =
            String.format(
                "Location name not found by fileset identifier: %s, location_name %s",
                filesetIdent, locationName);
        LOG.warn(message, e);
        throw (FileNotFoundException) new FileNotFoundException(message).initCause(e);
      }

      throw e;
    }
  }

  @VisibleForTesting
  Cache<FileSystemCacheKey, FileSystem> internalFileSystemCache() {
    return fileSystemCache;
  }

  @VisibleForTesting
  Cache<Map<String, String>, HdfsLogin> internalLoginSettingsCache() {
    return hdfsLoginSettingsCache;
  }

  @VisibleForTesting
  Set<FileSystem> allCreatedFileSystems() {
    return allCreatedFileSystems;
  }

  @VisibleForTesting
  ScheduledThreadPoolExecutor cacheCleaner() {
    return cacheCleaner;
  }

  /**
   * Lazy initialization of GravitinoClient using double-checked locking pattern. This ensures the
   * expensive client creation only happens when actually needed.
   *
   * @return the GravitinoClient
   */
  @VisibleForTesting
  GravitinoClient getGravitinoClient() {
    if (gravitinoClient == null) {
      synchronized (this) {
        if (gravitinoClient == null) {
          this.gravitinoClient = GravitinoVirtualFileSystemUtils.createClient(conf);
        }
      }
    }
    return gravitinoClient;
  }

  private void setCallerContextForGetFileLocation(FilesetDataOperation operation) {
    Map<String, String> contextMap = Maps.newHashMap();
    contextMap.put(
        FilesetAuditConstants.HTTP_HEADER_INTERNAL_CLIENT_TYPE,
        InternalClientType.HADOOP_GVFS.name());
    contextMap.put(FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION, operation.name());
    CallerContext callerContext = CallerContext.builder().withContext(contextMap).build();
    CallerContext.CallerContextHolder.set(callerContext);
  }

  /**
   * Get the actual file system by the given actual file path and properties. An HDFS file system is
   * cached under the login settings resolved from the properties, so the caller must not change
   * {@code allProperties} during the call.
   *
   * @param actualFilePath the actual file path.
   * @param allProperties the properties.
   * @return the actual file system.
   */
  protected FileSystem getActualFileSystemByPath(
      Path actualFilePath, Map<String, String> allProperties) {
    ensureOpen(actualFilePath);
    URI uri = actualFilePath.toUri();
    String scheme = uri.getScheme();
    Preconditions.checkArgument(
        StringUtils.isNotBlank(scheme), "Scheme of the actual file location cannot be null.");

    FileSystemProvider provider = getFileSystemProviderByScheme(scheme);
    UserGroupInformation ugi;
    try {
      ugi = UserGroupInformation.getCurrentUser();
    } catch (IOException e) {
      throw new GravitinoRuntimeException(
          e, "Cannot get current user for path: %s", actualFilePath);
    }
    if (!scheme.equals(SCHEME_HDFS)) {
      // Only an HDFS file system logs in with the settings of the properties.
      String authority = provider.getFullAuthority(actualFilePath, allProperties);
      return cachedFileSystem(
          actualFilePath,
          allProperties,
          provider,
          new FileSystemCacheKey(scheme, authority, ugi),
          null);
    }

    HdfsLogin login = hdfsLogin(actualFilePath, allProperties);
    FileSystem fs =
        cachedFileSystem(
            actualFilePath,
            allProperties,
            provider,
            hdfsCacheKey(scheme, provider, actualFilePath, ugi, login),
            login);
    if (fs == null) {
      ensureOpen(actualFilePath);
      // The properties no longer resolve to the cached settings. Newer settings that another
      // lookup cached meanwhile are kept.
      Map<String, String> stale = login.settings;
      hdfsLoginSettingsCache
          .asMap()
          .computeIfPresent(
              allProperties, (k, cached) -> cached.settings.equals(stale) ? null : cached);
      login = hdfsLogin(actualFilePath, allProperties);
      fs =
          cachedFileSystem(
              actualFilePath,
              allProperties,
              provider,
              hdfsCacheKey(scheme, provider, actualFilePath, ugi, login),
              login);
    }
    if (fs == null) {
      throw new GravitinoRuntimeException(
          "The login settings resolved for path %s changed while getting its FileSystem, or"
              + " another lookup put back older ones",
          actualFilePath);
    }
    return fs;
  }

  // The authority is built from the resolved settings, not from the properties alone, and ends
  // with the encoded settings, so the key stays (scheme, authority, user) whatever the login is.
  private static FileSystemCacheKey hdfsCacheKey(
      String scheme,
      FileSystemProvider provider,
      Path path,
      UserGroupInformation ugi,
      HdfsLogin login) {
    String authority =
        HDFSFileSystemProxy.loginSettingsToAuthority(
            provider.getFullAuthority(path, login.settings), login.encodedSettings);
    return new FileSystemCacheKey(scheme, authority, ugi);
  }

  // Drops the encoded login settings that every HDFS cache-key authority ends with.
  @VisibleForTesting
  @Nullable
  static String withoutLoginSettings(@Nullable String authority) {
    if (authority == null) {
      return null;
    }
    int separator = authority.lastIndexOf(HDFSFileSystemProxy.LOGIN_SETTINGS_SEPARATOR);
    return separator < 0 ? authority : authority.substring(0, separator);
  }

  // Returns null if the properties no longer resolve to the cached settings of the login. A null
  // result caches nothing.
  @Nullable
  private FileSystem cachedFileSystem(
      Path path,
      Map<String, String> properties,
      FileSystemProvider provider,
      FileSystemCacheKey key,
      @Nullable HdfsLogin login) {
    ensureOpen(path);
    String scheme = key.scheme();
    FileSystem fs =
        fileSystemCache.get(
            key,
            cacheKey -> {
              ensureOpen(path);
              try {
                // Reset the FileSystem service loader to make sure the FileSystem will reload the
                // service file systems, this is a temporary solution to fix the issue
                // https://github.com/apache/gravitino/issues/5609
                resetFileSystemServiceLoader(scheme);

                FileSystem created;
                if (login == null) {
                  created = provider.getFileSystem(path, properties);
                } else {
                  // checkedLoginConfiguration only throws RuntimeException (via
                  // resolveHdfsLoginForPath), so the IOException catch below does not apply to it.
                  Configuration loginConf = checkedLoginConfiguration(path, properties, login);
                  if (loginConf == null) {
                    return null;
                  }
                  created = createHdfsFileSystem(path, properties, loginConf);
                }
                // Track every FS we create so we can guarantee close() at GVFS shutdown,
                // even if the entry is later evicted from the cache (see #11303).
                if (!trackCreatedFileSystem(created)) {
                  GravitinoRuntimeException closedError = closedException(path);
                  try {
                    created.close();
                  } catch (Exception e) {
                    LOG.warn("Failed to close late FileSystem after GVFS shutdown: {}", created, e);
                    closedError.addSuppressed(e);
                  }
                  throw closedError;
                }
                afterTrackCreatedFileSystem();
                return created;
              } catch (IOException e) {
                throw new GravitinoRuntimeException(e, "Cannot get FileSystem for path: %s", path);
              }
            });
    if (fs != null && closed) {
      fileSystemCache.asMap().remove(key, fs);
      throw closedException(path);
    }
    return fs;
  }

  private void ensureOpen(Path path) {
    if (closed) {
      throw closedException(path);
    }
  }

  private static GravitinoRuntimeException closedException(Path path) {
    return new GravitinoRuntimeException(
        "Cannot get FileSystem for path: %s, GVFS operations is closed", path);
  }

  private boolean trackCreatedFileSystem(FileSystem fileSystem) {
    synchronized (closeLock) {
      if (closed) {
        return false;
      }
      allCreatedFileSystems.add(fileSystem);
      return true;
    }
  }

  /** Runs after a newly created FileSystem is tracked and before it is cached; tests close here. */
  @VisibleForTesting
  void afterTrackCreatedFileSystem() {}

  // The configuration to log in with: the one the settings were resolved from (claimed at most
  // once), or for settings found in the cache / already claimed one resolved again here, or null if
  // it no longer has those settings.
  @Nullable
  private Configuration checkedLoginConfiguration(
      Path path, Map<String, String> properties, HdfsLogin login) {
    Configuration conf = login.takeConfiguration();
    if (conf != null) {
      return conf;
    }
    HdfsLogin current = resolveHdfsLoginForPath(path, properties);
    return current.settings.equals(login.settings) ? current.takeConfiguration() : null;
  }

  // A hit uses the caller's map as it is; a miss keeps a copy as the key. Concurrent misses for
  // the same properties share one in-flight resolution.
  private HdfsLogin hdfsLogin(Path path, Map<String, String> properties) {
    HdfsLogin cached = hdfsLoginSettingsCache.getIfPresent(properties);
    if (cached != null) {
      return cached;
    }
    Map<String, String> kept = Collections.unmodifiableMap(new HashMap<>(properties));
    AtomicReference<HdfsLogin> hit = new AtomicReference<>();
    AtomicBoolean owner = new AtomicBoolean();
    CompletableFuture<HdfsLogin> inFlight =
        inFlightHdfsLoginResolutions.compute(
            kept,
            (key, current) -> {
              if (current != null) {
                return current;
              }
              HdfsLogin existing = hdfsLoginSettingsCache.getIfPresent(key);
              if (existing != null) {
                hit.set(existing);
                return null;
              }
              owner.set(true);
              return new CompletableFuture<>();
            });
    if (hit.get() != null) {
      return hit.get();
    }
    if (owner.get()) {
      try {
        HdfsLogin login = resolveHdfsLogin(kept);
        inFlightHdfsLoginResolutions.computeIfPresent(
            kept,
            (key, current) -> {
              if (current != inFlight) {
                return current;
              }
              putLoginSettings(key, new HdfsLogin(null, login.settings));
              return null;
            });
        inFlight.complete(login);
        return login;
      } catch (Throwable t) {
        inFlightHdfsLoginResolutions.computeIfPresent(
            kept, (key, current) -> current == inFlight ? null : current);
        inFlight.completeExceptionally(t);
        if (t instanceof RuntimeException) {
          throw new GravitinoRuntimeException(
              t, "Failed to resolve the login settings for path: %s", path);
        }
        throw t;
      }
    }
    try {
      return inFlight.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new GravitinoRuntimeException(
          e, "Interrupted when resolving the login settings for path: %s", path);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new GravitinoRuntimeException(
          cause, "Failed to resolve the login settings for path: %s", path);
    }
  }

  // Reading the config.resources files and expanding Hadoop variables can fail; Errors are left
  // as they are.
  private HdfsLogin resolveHdfsLoginForPath(Path path, Map<String, String> properties) {
    try {
      return resolveHdfsLogin(properties);
    } catch (RuntimeException e) {
      throw new GravitinoRuntimeException(
          e, "Failed to resolve the login settings for path: %s", path);
    }
  }

  // Every put goes through here. Puts first and then reads the flag, while close() sets the flag
  // and then clears, so either the lookup sees the flag or close() sees the entry.
  private void putLoginSettings(Map<String, String> properties, HdfsLogin login) {
    if (!closed) {
      beforePutLoginSettings();
      hdfsLoginSettingsCache.put(properties, login);
      if (closed) {
        hdfsLoginSettingsCache.invalidate(properties);
      }
    }
  }

  /** Runs after a put has seen the cache open and before it puts; tests close the cache here. */
  @VisibleForTesting
  void beforePutLoginSettings() {}

  /**
   * Builds the Hadoop configuration from the config.resources files of the properties, and resolves
   * its login settings, which include the config.resources paths.
   *
   * @param properties the merged properties of a fileset location
   * @return the settings and the configuration they were resolved from
   */
  @VisibleForTesting
  HdfsLogin resolveHdfsLogin(Map<String, String> properties) {
    Configuration hadoopConf = HDFSFileSystemProxy.hadoopConfiguration(properties);
    Map<String, String> settings =
        new HashMap<>(HDFSFileSystemProxy.loginSettings(properties, hadoopConf));
    // Other settings in these files, such as HA name services, may decide which cluster is reached.
    settings.put(CONFIG_RESOURCES, properties.getOrDefault(CONFIG_RESOURCES, ""));
    return new HdfsLogin(hadoopConf, Collections.unmodifiableMap(settings));
  }

  /**
   * Creates an HDFS file system that logs in with the given Hadoop configuration.
   *
   * @param path the HDFS path
   * @param properties the merged properties of the fileset location
   * @param hadoopConf the configuration the login settings of the cache key were resolved from
   * @return the file system
   * @throws IOException if the file system cannot be proxied
   */
  @VisibleForTesting
  FileSystem createHdfsFileSystem(
      Path path, Map<String, String> properties, Configuration hadoopConf) throws IOException {
    return new CheckedLoginHDFSFileSystemProxy(path, properties, hadoopConf).getProxy();
  }

  private void resetFileSystemServiceLoader(String fsScheme) {
    try {
      Map<String, Class<? extends FileSystem>> serviceFileSystems =
          (Map<String, Class<? extends FileSystem>>)
              FieldUtils.getField(FileSystem.class, "SERVICE_FILE_SYSTEMS", true).get(null);

      if (serviceFileSystems.containsKey(fsScheme)) {
        return;
      }

      // Set this value to false so that FileSystem will reload the service file systems when
      // needed.
      FieldUtils.getField(FileSystem.class, "FILE_SYSTEMS_LOADED", true).set(null, false);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private Cache<FileSystemCacheKey, FileSystem> newFileSystemCache(Configuration configuration) {
    int maxCapacity =
        configuration.getInt(
            GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_FILESET_CACHE_MAX_CAPACITY_KEY,
            GravitinoVirtualFileSystemConfiguration
                .FS_GRAVITINO_FILESET_CACHE_MAX_CAPACITY_DEFAULT);
    Preconditions.checkArgument(
        maxCapacity > 0,
        "'%s' should be greater than 0",
        GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_FILESET_CACHE_MAX_CAPACITY_KEY);

    long evictionMillsAfterAccess = evictionMillsAfterAccess(configuration);

    // Legacy fallback: close FS immediately on eviction (see #11303).
    final boolean closeOnEviction =
        configuration.getBoolean(
            GravitinoVirtualFileSystemConfiguration
                .FS_GRAVITINO_FILESET_CACHE_CLOSE_ON_EVICTION_KEY,
            GravitinoVirtualFileSystemConfiguration
                .FS_GRAVITINO_FILESET_CACHE_CLOSE_ON_EVICTION_DEFAULT);
    if (closeOnEviction) {
      LOG.warn(
          "'{}' is enabled; FileSystem will be closed on cache eviction (legacy behaviour, see #11303).",
          GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_FILESET_CACHE_CLOSE_ON_EVICTION_KEY);
    }

    Caffeine<Object, Object> cacheBuilder =
        Caffeine.newBuilder()
            .maximumSize(maxCapacity)
            // Since Caffeine does not ensure that removalListener will be involved after expiration
            // We use a scheduler with one thread to clean up expired fs.
            .scheduler(Scheduler.forScheduledExecutorService(cacheCleaner))
            .removalListener(
                (key, value, cause) -> {
                  FileSystemCacheKey cacheKey = (FileSystemCacheKey) key;
                  String user =
                      cacheKey == null || cacheKey.ugi() == null
                          ? null
                          : cacheKey.ugi().getUserName();
                  // For HDFS, the encoded login settings after the last separator may hold a
                  // keytab URI, so only what comes before them is logged.
                  String loggedAuthority =
                      cacheKey == null
                          ? null
                          : SCHEME_HDFS.equals(cacheKey.scheme())
                              ? withoutLoginSettings(cacheKey.authority())
                              : cacheKey.authority();
                  LOG.debug(
                      "Removing FileSystem from cache: scheme={}, authority={}, user={}, cause={}",
                      cacheKey == null ? null : cacheKey.scheme(),
                      loggedAuthority,
                      user,
                      cause);
                  if (closeOnEviction) {
                    FileSystem fs = (FileSystem) value;
                    if (fs != null) {
                      boolean removed;
                      synchronized (closeLock) {
                        removed = allCreatedFileSystems.remove(fs);
                      }
                      if (removed) {
                        try {
                          fs.close();
                        } catch (IOException e) {
                          LOG.error(
                              "Failed to close cached FileSystem: scheme={}, authority={}, user={}, cause={}",
                              cacheKey == null ? null : cacheKey.scheme(),
                              loggedAuthority,
                              user,
                              cause,
                              e);
                        }
                      }
                    }
                    return;
                  }
                  // Default: do not close on eviction; close is deferred to GVFS shutdown.
                });
    cacheBuilder.expireAfterAccess(evictionMillsAfterAccess, TimeUnit.MILLISECONDS);
    return cacheBuilder.build();
  }

  private static long evictionMillsAfterAccess(Configuration configuration) {
    long evictionMillsAfterAccess =
        configuration.getLong(
            GravitinoVirtualFileSystemConfiguration
                .FS_GRAVITINO_FILESET_CACHE_EVICTION_MILLS_AFTER_ACCESS_KEY,
            GravitinoVirtualFileSystemConfiguration
                .FS_GRAVITINO_FILESET_CACHE_EVICTION_MILLS_AFTER_ACCESS_DEFAULT);
    Preconditions.checkArgument(
        evictionMillsAfterAccess > 0,
        "'%s' should be greater than 0",
        GravitinoVirtualFileSystemConfiguration
            .FS_GRAVITINO_FILESET_CACHE_EVICTION_MILLS_AFTER_ACCESS_KEY);
    return evictionMillsAfterAccess;
  }

  @VisibleForTesting
  Map<String, String> getAllProperties(NameIdentifier filesetIdent) {
    String schemaName = filesetIdent.namespace().level(2);
    // Go through the metadata cache when it is enabled, so that an operation does not reload the
    // catalog, schema and fileset. Secrets are not cached and are still fetched on every call.
    NameIdentifier catalogIdent =
        NameIdentifier.of(filesetIdent.namespace().level(0), filesetIdent.namespace().level(1));
    NameIdentifier schemaIdent =
        NameIdentifier.of(
            filesetIdent.namespace().level(0),
            filesetIdent.namespace().level(1),
            filesetIdent.namespace().level(2));
    Catalog catalog = loadCatalog(catalogIdent);
    Schema schema =
        getFilesetMetadataCache()
            .map(cache -> cache.getSchema(schemaIdent))
            .orElseGet(() -> catalog.asSchemas().loadSchema(schemaName));
    Fileset fileset =
        getFilesetMetadataCache()
            .map(cache -> cache.getFileset(filesetIdent))
            .orElseGet(() -> loadFileset(filesetIdent, catalog.asFilesetCatalog()));

    Map<String, String> all = new HashMap<>();
    putPropsAndSecrets(all, catalog.properties(), catalog.supportsSecrets());
    putStaticCatalogCredentialInfo(all, catalog);
    putPropsAndSecrets(all, schema.properties(), schema.supportsSecrets());
    putPropsAndSecrets(all, fileset.properties(), fileset.supportsSecrets());
    all.putAll(extractNonDefaultConfig(conf));
    return all;
  }

  private static void putPropsAndSecrets(
      Map<String, String> target, Map<String, String> props, SupportsSecrets secrets) {
    if (props != null) {
      // Masked placeholders must not enter HCFS conf or overwrite later getSecrets/getCredentials
      // plaintext (same as Python GVFS). Static-credential key filtering is server-side only.
      target.putAll(omitMaskedProperties(props));
    }
    if (secrets != null) {
      target.putAll(secrets.getSecrets());
    }
  }

  /**
   * Returns a copy of {@code properties} with masked placeholders removed. Aligns with Python GVFS
   * {@code _omit_masked_properties}.
   */
  private static Map<String, String> omitMaskedProperties(
      @Nullable Map<String, String> properties) {
    if (properties == null || properties.isEmpty()) {
      return ImmutableMap.of();
    }
    Map<String, String> filtered = new HashMap<>();
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (key == null || value == null || MASKED_PROPERTY_VALUE.equals(value)) {
        continue;
      }
      filtered.put(key, value);
    }
    return ImmutableMap.copyOf(filtered);
  }

  /**
   * Merges static ({@code expireTimeInMs == 0}) {@link Credential#credentialInfo()} from catalog
   * {@code getCredentials} into GVFS configuration. Invoked when a filesystem is created, so
   * results are not cached here — rotated keys are picked up on the next filesystem build. Expiring
   * credentials are skipped; path token vending uses a separate fileset path.
   */
  private void putStaticCatalogCredentialInfo(Map<String, String> target, Catalog catalog) {
    if (catalog == null) {
      return;
    }
    Map<String, String> loaded = loadStaticCatalogCredentialInfo(catalog);
    if (loaded != null && !loaded.isEmpty()) {
      target.putAll(loaded);
    }
  }

  /**
   * Loads static catalog credential info.
   *
   * @return a map of static credential info (may be empty), or {@code null} if loading failed
   *     transiently
   */
  @Nullable
  private static Map<String, String> loadStaticCatalogCredentialInfo(Catalog catalog) {
    Map<String, String> staticInfo = new HashMap<>();
    try {
      SupportsCredentials supportsCredentials = catalog.supportsCredentials();
      if (supportsCredentials == null) {
        return staticInfo;
      }
      Credential[] credentials = supportsCredentials.getCredentials();
      if (credentials == null) {
        return staticInfo;
      }
      for (Credential credential : credentials) {
        if (credential == null
            || credential.expireTimeInMs() != 0
            || credential.credentialInfo() == null) {
          continue;
        }
        staticInfo.putAll(credential.credentialInfo());
      }
    } catch (UnsupportedOperationException | NotFoundException e) {
      LOG.debug(
          "Catalog {} does not support credential recovery via getCredentials: {}",
          catalog.name(),
          e.toString());
    } catch (ForbiddenException e) {
      // Catalog-wide credentials are optional; fileset path authorization is separate.
      LOG.debug(
          "Catalog credentials for {} are not permitted; using fileset credential vending",
          catalog.name());
    } catch (RESTException e) {
      LOG.warn(
          "Failed to load static credentials for catalog {} via getCredentials; continuing without"
              + " them: {}",
          catalog.name(),
          e.toString());
      return null;
    }
    return staticInfo;
  }

  private Map<String, String> getNecessaryProperties(Map<String, String> properties) {
    return properties.entrySet().stream()
        .filter(property -> CATALOG_NECESSARY_PROPERTIES_TO_KEEP.contains(property.getKey()))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private Map<String, String> getCredentialProperties(
      FileSystemProvider fileSystemProvider,
      NameIdentifier filesetIdentifier,
      String locationName) {
    // Do not support credential vending, we do not need to add any credential properties.
    if (!(fileSystemProvider instanceof SupportsCredentialVending)) {
      return ImmutableMap.of();
    }

    ImmutableMap.Builder<String, String> mapBuilder = ImmutableMap.builder();
    try {
      Fileset fileset = getFileset(filesetIdentifier);
      GravitinoVirtualFileSystemUtils.setCallerContextForGetCredentials(locationName);
      Credential[] credentials = fileset.supportsCredentials().getCredentials();
      if (credentials.length > 0) {
        mapBuilder.put(
            GravitinoFileSystemCredentialsProvider.GVFS_CREDENTIAL_PROVIDER,
            DefaultGravitinoFileSystemCredentialsProvider.class.getCanonicalName());
        mapBuilder.put(
            GravitinoFileSystemCredentialsProvider.GVFS_NAME_IDENTIFIER,
            filesetIdentifier.toString());

        SupportsCredentialVending supportsCredentialVending =
            (SupportsCredentialVending) fileSystemProvider;
        mapBuilder.putAll(supportsCredentialVending.getFileSystemCredentialConf(credentials));
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    } finally {
      CallerContext.CallerContextHolder.remove();
    }

    return mapBuilder.build();
  }

  private FileSystemProvider getFileSystemProviderByScheme(String scheme) {
    FileSystemProvider provider = fileSystemProvidersMap.get(scheme);
    if (provider == null) {
      throw new GravitinoRuntimeException(
          "Unsupported file system scheme: %s for %s.",
          scheme, GravitinoVirtualFileSystemConfiguration.GVFS_SCHEME);
    }
    return provider;
  }

  private ThreadFactory newDaemonThreadFactory(String name) {
    return new ThreadFactoryBuilder().setDaemon(true).setNameFormat(name + "-%d").build();
  }

  private Map<String, FileSystemProvider> getFileSystemProviders() {
    Map<String, FileSystemProvider> resultMap = Maps.newHashMap();
    ServiceLoader<FileSystemProvider> allFileSystemProviders =
        ServiceLoader.load(FileSystemProvider.class);

    Streams.stream(allFileSystemProviders.iterator())
        .forEach(
            fileSystemProvider -> {
              if (resultMap.containsKey(fileSystemProvider.scheme())) {
                throw new UnsupportedOperationException(
                    String.format(
                        "File system provider: '%s' with scheme '%s' already exists in the provider list, "
                            + "please make sure the file system provider scheme is unique.",
                        fileSystemProvider.getClass().getName(), fileSystemProvider.scheme()));
              }
              resultMap.put(fileSystemProvider.scheme(), fileSystemProvider);
            });
    return resultMap;
  }

  private String initCurrentLocationName(Configuration configuration) {
    // get from configuration first, otherwise use the env variable
    // if both are not set, return null which means use the default location
    return Optional.ofNullable(configuration.get(FS_GRAVITINO_CURRENT_LOCATION_NAME))
        .orElse(System.getenv(currentLocationEnvVar));
  }

  private void addDelegationTokens(
      FileSystem fileSystem,
      String renewer,
      Credentials credentials,
      String currentUser,
      List<Token<?>> tokenList) {
    // Collect into a copy, so a token owned by another user never reaches the caller.
    Credentials fetched = new Credentials(credentials);
    try {
      fileSystem.addDelegationTokens(renewer, fetched);
    } catch (IOException e) {
      LOG.warn("Failed to add delegation tokens for filesystem: {}", fileSystem.getUri(), e);
      return;
    }
    for (Map.Entry<Text, Token<? extends TokenIdentifier>> entry :
        fetched.getTokenMap().entrySet()) {
      Token<?> token = entry.getValue();
      if (credentials.getToken(entry.getKey()) != null) {
        continue;
      }
      if (!isOwnedBy(token, currentUser)) {
        LOG.warn(
            "Skipping delegation token for {} owned by another user than {}",
            entry.getKey(),
            currentUser);
        continue;
      }
      credentials.addToken(entry.getKey(), token);
      tokenList.add(token);
    }
  }

  private static boolean isOwnedBy(Token<?> token, String user) {
    TokenIdentifier identifier;
    try {
      identifier = token.decodeIdentifier();
    } catch (IOException e) {
      return false;
    }
    // Tokens without an owner, such as those of some object stores, are not tied to a user.
    if (!(identifier instanceof AbstractDelegationTokenIdentifier)) {
      return true;
    }
    return user.equals(
        ((AbstractDelegationTokenIdentifier) identifier).getUser().getShortUserName());
  }
}
