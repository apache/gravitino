# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
# pylint: disable=too-many-lines
import logging
import os
import sys
import threading
import time
from abc import ABC, abstractmethod
from pathlib import PurePosixPath
from typing import Any, Dict, Tuple, Optional, List
from urllib.error import URLError
from urllib.parse import urlparse

from cachetools import TTLCache, LRUCache
from fsspec import AbstractFileSystem
from fsspec.utils import tokenize
from readerwriterlock import rwlock

from gravitino.api.credential.credential import Credential
from gravitino.api.file.fileset import Fileset
from gravitino.api.schema import Schema
from gravitino.audit.caller_context import CallerContextHolder, CallerContext
from gravitino.audit.fileset_audit_constants import FilesetAuditConstants
from gravitino.audit.fileset_data_operation import FilesetDataOperation
from gravitino.audit.internal_client_type import InternalClientType
from gravitino.client.fileset_catalog import FilesetCatalog
from gravitino.client.gravitino_client_config import GravitinoClientConfig
from gravitino.exceptions.base import (
    GravitinoRuntimeException,
    ForbiddenException,
    IllegalArgumentException,
    NoSuchCredentialException,
    NoSuchLocationNameException,
    NotFoundException,
    RESTException,
)
from gravitino.filesystem.gvfs_config import GVFSConfig
from gravitino.filesystem.gvfs_storage_handler import get_storage_handler_by_path
from gravitino.filesystem.gvfs_utils import (
    get_sub_path_from_virtual_path,
    extract_identifier,
    create_client,
)
from gravitino.name_identifier import NameIdentifier

logger = logging.getLogger(__name__)

PROTOCOL_NAME = "gvfs"

TIME_WITHOUT_EXPIRATION = sys.maxsize

# The server returns this placeholder for hidden and secret-bound property values.
_MASKED_PROPERTY_VALUE = "******"

# Maps Gravitino credentialInfo / catalog property keys to Python GVFS option names.
_CREDENTIAL_INFO_TO_GVFS_KEYS = {
    "s3-access-key-id": GVFSConfig.GVFS_FILESYSTEM_S3_ACCESS_KEY,
    "s3-secret-access-key": GVFSConfig.GVFS_FILESYSTEM_S3_SECRET_KEY,
    "oss-access-key-id": GVFSConfig.GVFS_FILESYSTEM_OSS_ACCESS_KEY,
    "oss-secret-access-key": GVFSConfig.GVFS_FILESYSTEM_OSS_SECRET_KEY,
    "azure-storage-account-name": GVFSConfig.GVFS_FILESYSTEM_AZURE_ACCOUNT_NAME,
    "azure-storage-account-key": GVFSConfig.GVFS_FILESYSTEM_AZURE_ACCOUNT_KEY,
}


class _OperationScope:  # pylint: disable=too-few-public-methods
    """Shares catalogs and filesets loaded during a single GVFS operation."""

    def __init__(self, scope_local: threading.local):
        self._scope_local = scope_local
        self._outermost = getattr(scope_local, "scope", None) is None
        self.catalogs: Dict[NameIdentifier, Any] = {}
        # Keyed by fileset_catalog identity so a fileset loaded through an
        # overriding _get_fileset_catalog is not reused for another catalog.
        self.filesets: Dict[int, Tuple[object, Dict[NameIdentifier, Fileset]]] = {}

    def __enter__(self):
        if self._outermost:
            self._scope_local.scope = self
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._outermost:
            delattr(self._scope_local, "scope")


class FileSystemCacheKey:
    """
    A cache key for filesystem instances following fsspec's native caching behavior.

    This key is based on:
    - Process ID (ensures cache is process-specific, like fsspec)
    - Thread ID (ensures thread-specific caching, like fsspec)
    - Filesystem scheme (e.g., 's3', 'gs', 'hdfs', 'file')
    - Authority (e.g., bucket name, host:port)
    - Configuration token (hashable representation of credentials and config)

    This matches fsspec's _Cached metaclass caching strategy which includes both
    process ID and thread ID in the cache key. While this differs from Java GVFS
    (which shares filesystems across threads), it provides better thread isolation
    and matches Python's ecosystem conventions.
    """

    def __init__(
        self,
        scheme: str,
        authority: Optional[str],
        credentials,
        fileset_props: Dict[str, str],
        extra_kwargs: Dict,
    ):
        """
        Initialize a FileSystemCacheKey.

        Args:
            scheme: The filesystem scheme (e.g., 's3', 'gs', 'hdfs', 'file')
            authority: The authority part of the URI (e.g., bucket name, host:port)
            credentials: The credentials for the filesystem
            fileset_props: The fileset properties
            extra_kwargs: Extra keyword arguments
        """
        self._pid = os.getpid()
        self._thread_id = threading.get_ident()
        self._scheme = scheme
        self._authority = authority

        # Use fsspec's tokenize to create a hashable representation
        # This ensures consistent hashing for equivalent configurations
        self._token = tokenize(
            scheme,
            authority,
            credentials,
            fileset_props,
            extra_kwargs,
        )

    def __eq__(self, other):
        if not isinstance(other, FileSystemCacheKey):
            return False
        return (
            self._pid == other._pid
            and self._thread_id == other._thread_id
            and self._token == other._token
        )

    def __hash__(self):
        return hash((self._pid, self._thread_id, self._token))

    def __repr__(self):
        return (
            f"FileSystemCacheKey(pid={self._pid}, thread={self._thread_id}, "
            f"scheme={self._scheme}, authority={self._authority})"
        )


class BaseGVFSOperations(ABC):
    """
    Abstract base class for Gravitino Virtual File System operations.

    This class provides the core functionality for interacting with the Gravitino Virtual File
    System, including operations for file manipulation, directory management, and credential
    handling. It handles the mapping between virtual paths in the Gravitino namespace and actual file
    paths in underlying storage systems.

    Implementations of this class should provide the specific behaviors for each file system
    operation.
    """

    # pylint: disable=too-many-instance-attributes

    SLASH = "/"

    ENV_CURRENT_LOCATION_NAME_ENV_VAR_DEFAULT = "CURRENT_LOCATION_NAME"
    ENABLE_CREDENTIAL_VENDING_DEFAULT = False
    ENABLE_FILESET_METADATA_CACHE_DEFAULT = False
    AUTO_CREATE_LOCATION_DEFAULT = True

    @staticmethod
    def _parse_boolean_option(options, key, default):
        # Options are typed Dict[str, str], so values loaded from
        # properties, JSON or env vars arrive as strings. A raw "false"
        # is truthy, so parse it instead of trusting truthiness.
        if options is None or options.get(key) is None:
            return default
        value = options[key]
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized == "true":
                return True
            if normalized == "false":
                return False
        raise IllegalArgumentException(
            f"Option '{key}' must be a boolean or 'true'/'false', got {value!r}"
        )

    def __init__(
        self,
        server_uri: str = None,
        metalake_name: str = None,
        options: Dict = None,
        **kwargs,
    ):
        self._metalake = metalake_name
        self._options = options

        # Store client parameters for lazy initialization
        self._server_uri = server_uri
        self._request_headers = (
            None
            if options is None
            else {
                key[
                    len(GVFSConfig.GVFS_FILESYSTEM_CLIENT_REQUEST_HEADER_PREFIX) :
                ]: value
                for key, value in options.items()
                if key.startswith(
                    GVFSConfig.GVFS_FILESYSTEM_CLIENT_REQUEST_HEADER_PREFIX
                )
            }
        )

        self._client_config = (
            None
            if options is None
            else {
                key.replace(
                    GVFSConfig.GVFS_FILESYSTEM_CLIENT_CONFIG_PREFIX,
                    GravitinoClientConfig.GRAVITINO_CLIENT_CONFIG_PREFIX,
                ): value
                for key, value in options.items()
                if key.startswith(GVFSConfig.GVFS_FILESYSTEM_CLIENT_CONFIG_PREFIX)
            }
        )

        # Cached filesystems have no matching shutdown hook for a shared pool.
        if self._client_config and (
            GravitinoClientConfig.CLIENT_CONNECTION_POOL_SIZE in self._client_config
        ):
            raise ValueError(
                "GVFS does not support gvfs_gravitino_client_connection_pool_size"
            )

        # Lazy initialization - client is created on first access
        self._client = None
        self._client_lock = threading.Lock()

        cache_size = (
            GVFSConfig.DEFAULT_CACHE_SIZE
            if options is None
            else options.get(GVFSConfig.CACHE_SIZE, GVFSConfig.DEFAULT_CACHE_SIZE)
        )
        cache_expired_time = (
            GVFSConfig.DEFAULT_CACHE_EXPIRED_TIME
            if options is None
            else options.get(
                GVFSConfig.CACHE_EXPIRED_TIME, GVFSConfig.DEFAULT_CACHE_EXPIRED_TIME
            )
        )
        self._auto_create_location = self._parse_boolean_option(
            options,
            GVFSConfig.GVFS_FILESYSTEM_AUTO_CREATE_LOCATION,
            self.AUTO_CREATE_LOCATION_DEFAULT,
        )
        self._filesystem_cache = TTLCache(maxsize=cache_size, ttl=cache_expired_time)
        self._cache_lock = rwlock.RWLockFair()

        self._credential_cache: LRUCache = LRUCache(maxsize=cache_size)
        self._credential_cache_lock = rwlock.RWLockFair()

        self._enable_fileset_metadata_cache = self._parse_boolean_option(
            options,
            GVFSConfig.GVFS_FILESYSTEM_ENABLE_FILESET_METADATA_CACHE,
            self.ENABLE_FILESET_METADATA_CACHE_DEFAULT,
        )
        if self._enable_fileset_metadata_cache:
            self._catalog_cache = LRUCache(maxsize=100)
            self._catalog_cache_lock = rwlock.RWLockFair()

            self._fileset_cache = LRUCache(maxsize=10000)
            self._fileset_cache_lock = rwlock.RWLockFair()

            self._schema_cache = LRUCache(maxsize=1000)
            self._schema_cache_lock = rwlock.RWLockFair()

        self._enable_credential_vending = self._parse_boolean_option(
            options,
            GVFSConfig.GVFS_FILESYSTEM_ENABLE_CREDENTIAL_VENDING,
            self.ENABLE_CREDENTIAL_VENDING_DEFAULT,
        )
        self._current_location_name = self._init_current_location_name()
        self._scope_local = threading.local()
        self._kwargs = kwargs

    def _get_gravitino_client(self):
        """Get the GravitinoClient, creating it lazily on first access.
        Uses double-checked locking for thread-safe lazy initialization.
        :return: The GravitinoClient instance
        """
        if self._client is None:
            with self._client_lock:
                if self._client is None:
                    self._client = create_client(
                        self._options,
                        self._server_uri,
                        self._metalake,
                        self._request_headers,
                        self._client_config,
                    )
        return self._client

    @property
    def current_location_name(self):
        return self._current_location_name

    @abstractmethod
    def ls(self, path, detail=True, **kwargs):
        """List the files and directories info of the path.
        :param path: Virtual fileset path
        :param detail: Whether to show the details for the files and directories info
        :param kwargs: Extra args
        :return If details is true, returns a list of file info dicts, else returns a list of file paths
        """
        pass

    @abstractmethod
    def info(self, path, **kwargs):
        """Get file info.
        :param path: Virtual fileset path
        :param kwargs: Extra args
        :return A file info dict
        """
        pass

    @abstractmethod
    def exists(self, path, **kwargs):
        """Check if a file or a directory exists.
        :param path: Virtual fileset path
        :param kwargs: Extra args
        :return If a file or directory exists, it returns True, otherwise False
        """
        pass

    @abstractmethod
    def cp_file(self, path1, path2, **kwargs):
        """Copy a file.
        :param path1: Virtual src fileset path
        :param path2: Virtual dst fileset path, should be consistent with the src path fileset identifier
        :param kwargs: Extra args
        """
        pass

    @abstractmethod
    def mv(self, path1, path2, recursive=False, maxdepth=None, **kwargs):
        """Move a file to another directory.
         This can move a file to another existing directory.
         If the target path directory does not exist, an exception will be thrown.
        :param path1: Virtual src fileset path
        :param path2: Virtual dst fileset path, should be consistent with the src path fileset identifier
        :param recursive: Whether to move recursively
        :param maxdepth: Maximum depth of recursive move
        :param kwargs: Extra args
        """
        pass

    @abstractmethod
    def rm(self, path, recursive=False, maxdepth=None):
        """Remove a file or directory.
        :param path: Virtual fileset path
        :param recursive: Whether to remove the directory recursively.
                When removing a directory, this parameter should be True.
        :param maxdepth: The maximum depth to remove the directory recursively.
        """
        pass

    @abstractmethod
    def rm_file(self, path):
        """Remove a file.
        :param path: Virtual fileset path
        """
        pass

    @abstractmethod
    def rmdir(self, path):
        """Remove a directory.
        It will delete a directory and all its contents recursively for PyArrow.HadoopFileSystem.
        And it will throw an exception if delete a directory which is non-empty for LocalFileSystem.
        :param path: Virtual fileset path
        """
        pass

    @abstractmethod
    def open(
        self,
        path,
        mode="rb",
        block_size=None,
        cache_options=None,
        compression=None,
        **kwargs,
    ):
        """Open a file to read/write/append.
        :param path: Virtual fileset path
        :param mode: The mode now supports: rb(read), wb(write), ab(append). See builtin ``open()``
        :param block_size: Some indication of buffering - this is a value in bytes
        :param cache_options: Extra arguments to pass through to the cache
        :param compression: If given, open file using compression codec
        :param kwargs: Extra args
        :return A file-like object from the filesystem
        """
        pass

    @abstractmethod
    def mkdir(self, path, create_parents=True, **kwargs):
        """Make a directory.
        if create_parents=True, this is equivalent to ``makedirs``.

        :param path: Virtual fileset path
        :param create_parents: Create parent directories if missing when set to True
        :param kwargs: Extra args
        """
        pass

    @abstractmethod
    def makedirs(self, path, exist_ok=True):
        """Make a directory recursively.
        :param path: Virtual fileset path
        :param exist_ok: Continue if a directory already exists
        """
        pass

    @abstractmethod
    def created(self, path):
        """Return the created timestamp of a file as a datetime.datetime
        Only supports for `fsspec.LocalFileSystem` now.
        :param path: Virtual fileset path
        :return Created time(datetime.datetime)
        """
        pass

    @abstractmethod
    def modified(self, path):
        """Returns the modified time of the path file if it exists.
        :param path: Virtual fileset path
        :return Modified time(datetime.datetime)
        """
        pass

    @abstractmethod
    def cat_file(self, path, start=None, end=None, **kwargs):
        """Get the content of a file.
        :param path: Virtual fileset path
        :param start: The offset in bytes to start reading from. It can be None.
        :param end: The offset in bytes to end reading at. It can be None.
        :param kwargs: Extra args
        :return File content
        """
        pass

    @abstractmethod
    def get_file(self, rpath, lpath=None, callback=None, outfile=None, **kwargs):
        """Copy single remote file to local.
        :param rpath: Remote file path
        :param lpath: Local file path
        :param callback: The callback class
        :param outfile: The output file path
        :param kwargs: Extra args
        """
        pass

    @staticmethod
    def _pre_process_path(virtual_path):
        """Pre-process the path.
         This method uniformly processes `gvfs://fileset/{catalog}/{schema}/{fileset_name}/xxx`
         into the format of `fileset/{catalog}/{schema}/{fileset_name}/xxx`.
         The conversion is necessary because some implementations of `PyArrow` and `fsspec`
         can only recognize this format.
        :param virtual_path: The virtual path
        :return The pre-processed path
        """
        if isinstance(virtual_path, PurePosixPath):
            pre_processed_path = virtual_path.as_posix()
        else:
            pre_processed_path = virtual_path
        gvfs_prefix = f"{PROTOCOL_NAME}://"
        if pre_processed_path.startswith(gvfs_prefix):
            pre_processed_path = pre_processed_path[len(gvfs_prefix) :]
        if not pre_processed_path.startswith("fileset/"):
            raise GravitinoRuntimeException(
                f"Invalid path:`{pre_processed_path}`. Expected path to start with `fileset/`."
                " Example: fileset/{fileset_catalog}/{schema}/{fileset_name}/{sub_path}."
            )
        return pre_processed_path

    def _assert_same_fileset(self, gvfs_path1: str, gvfs_path2: str):
        """Assert that the two gvfs paths are the same fileset.
        :param gvfs_path1: The first gvfs path
        :param gvfs_path2: The second gvfs path
        """
        src_path = self._pre_process_path(gvfs_path1)
        dst_path = self._pre_process_path(gvfs_path2)
        src_identifier: NameIdentifier = extract_identifier(self._metalake, src_path)
        dst_identifier: NameIdentifier = extract_identifier(self._metalake, dst_path)
        if src_identifier != dst_identifier:
            raise GravitinoRuntimeException(
                f"Destination file path identifier: `{dst_identifier}` should be same with src file path "
                f"identifier: `{src_identifier}`."
            )

    def _init_current_location_name(self):
        """Initialize the current location name.
         get from configuration first, otherwise use the env variable
         if both are not set, return null which means use the default location
        :return: The current location name
        """
        current_location_name_env_var = (
            self._options.get(GVFSConfig.GVFS_FILESYSTEM_CURRENT_LOCATION_NAME_ENV_VAR)
            if self._options
            else None
        ) or self.ENV_CURRENT_LOCATION_NAME_ENV_VAR_DEFAULT

        return (
            self._options.get(GVFSConfig.GVFS_FILESYSTEM_CURRENT_LOCATION_NAME)
            if self._options
            else None
        ) or os.environ.get(current_location_name_env_var)

    def _get_actual_filesystem(
        self, gvfs_path: str, location_name: str
    ) -> AbstractFileSystem:
        """Get the actual filesystem based on the gvfs path.
        :param gvfs_path: The gvfs path
        :param location_name: The location name, None means the default location
        :return: The actual filesystem
        """
        fileset_ident: NameIdentifier = extract_identifier(self._metalake, gvfs_path)
        return self._get_actual_filesystem_by_location_name(
            fileset_ident, location_name
        )

    def _merge_fileset_properties(
        self,
        fileset_ident: NameIdentifier,
        actual_location: str,
    ) -> Dict[str, str]:
        """Merge properties from catalog, schema, fileset, options, and configs.

        Combines default load*.properties() with get_secrets() for non-credential
        secrets, and static catalog get_credentials().credential_info()
        (expire_time_in_ms == 0 only) for cloud/JDBC credential fields. Typed path
        credentials remain available via get_credentials on the fileset when
        credential vending is enabled.

        :param fileset_ident: The fileset identifier
        :param actual_location: The actual storage location
        :return: Merged properties dictionary
        """
        metalake_name = fileset_ident.namespace().level(0)
        catalog_name = fileset_ident.namespace().level(1)
        schema_name = fileset_ident.namespace().level(2)
        if self._enable_fileset_metadata_cache:
            # Go through the metadata cache so that an operation does not reload the
            # catalog, schema and fileset. Secrets are not cached and are still
            # fetched on every call.
            catalog = self._get_fileset_catalog(
                NameIdentifier.of(metalake_name, catalog_name)
            )
            schema = self._get_fileset_schema(
                NameIdentifier.of(metalake_name, catalog_name, schema_name)
            )
            fileset = self._get_fileset(fileset_ident)
        else:
            catalog = self._load_catalog(NameIdentifier.of(metalake_name, catalog_name))
            schema = catalog.as_schemas().load_schema(schema_name)
            fileset = self._load_fileset(fileset_ident, catalog.as_fileset_catalog())
        # Masked placeholders are skipped, as the Java client does: a cached entry can still
        # hold one for a secret removed since, which would overwrite a value merged before it.
        fileset_props = self._omit_masked_properties(catalog.properties())
        fileset_props.update(catalog.get_secrets())
        self._merge_static_catalog_credentials(fileset_props, catalog)
        fileset_props.update(self._omit_masked_properties(schema.properties()))
        fileset_props.update(schema.get_secrets())
        fileset_props.update(self._omit_masked_properties(fileset.properties()))
        fileset_props.update(fileset.get_secrets())
        if self._options:
            fileset_props.update(self._options)
        # Get user-defined configurations for the actual location
        # Apply after global options so path-specific configs take precedence
        user_defined_configs = self._get_user_defined_configs(actual_location)
        fileset_props.update(user_defined_configs)
        return fileset_props

    @staticmethod
    def _omit_masked_properties(properties) -> Dict[str, str]:
        props = properties or {}
        return {k: v for k, v in props.items() if v != _MASKED_PROPERTY_VALUE}

    def _merge_static_catalog_credentials(
        self, fileset_props: Dict[str, str], catalog
    ) -> None:
        """Overlay static catalog credential_info into fileset_props.

        Called when a filesystem is created, so results are not cached here — rotated
        keys are picked up on the next filesystem build.
        """
        loaded = self._load_static_catalog_credential_info(catalog)
        if loaded:
            fileset_props.update(loaded)

    @staticmethod
    def _load_static_catalog_credential_info(catalog) -> Optional[Dict[str, str]]:
        """Load expire==0 credential_info and map keys to GVFS option names.

        Returns an empty dict when catalog credentials are unsupported, absent, or denied.
        Returns None on transient REST failure.
        """
        static_info: Dict[str, str] = {}
        try:
            supports_credentials = catalog.support_credentials()
            for credential in supports_credentials.get_credentials() or []:
                if credential is None:
                    continue
                if credential.expire_time_in_ms() != 0:
                    continue
                info = credential.credential_info() or {}
                for key, value in info.items():
                    if value is None:
                        continue
                    static_info[key] = value
                    gvfs_key = _CREDENTIAL_INFO_TO_GVFS_KEYS.get(key)
                    if gvfs_key:
                        static_info[gvfs_key] = value
        except (
            AttributeError,
            NotImplementedError,
            TypeError,
            NotFoundException,
            NoSuchCredentialException,
        ) as exc:
            logger.debug(
                "Catalog does not support credential recovery via get_credentials: %s",
                exc,
            )
        except ForbiddenException:
            # Catalog-wide credentials are optional; fileset path authorization is separate.
            logger.debug(
                "Catalog credentials are not permitted; using fileset credential vending"
            )
        except RESTException as exc:
            logger.warning(
                "Failed to load static credentials via get_credentials; continuing without them: %s",
                exc,
            )
            return None
        except URLError as exc:
            # Transport failures (e.g. connection refused) are not wrapped as RESTException.
            logger.warning(
                "Failed to load static credentials via get_credentials; continuing without them: %s",
                exc,
            )
            return None
        return static_info

    def _get_actual_filesystem_by_location_name(
        self, fileset_ident: NameIdentifier, location_name: str
    ) -> AbstractFileSystem:
        """Get the actual filesystem based on the fileset identifier and location name.

        This method loads the fileset metadata, resolves the storage location, gathers
        credentials, and delegates to _get_filesystem for the actual filesystem caching.

        :param fileset_ident: The fileset identifier
        :param location_name: The location name, None means the default location
        :return: The actual filesystem
        """
        with self._open_operation_scope():
            fileset = self._get_fileset(fileset_ident)

            # Determine target location name
            target_location_name = (
                location_name
                or fileset.properties().get(fileset.PROPERTY_DEFAULT_LOCATION_NAME)
                or fileset.LOCATION_NAME_UNKNOWN
            )

            # Get the actual storage location
            actual_location = fileset.storage_locations().get(target_location_name)
            if actual_location is None:
                raise NoSuchLocationNameException(
                    f"Cannot find the location: {target_location_name} in fileset: {fileset_ident}"
                )

            fileset_props = self._merge_fileset_properties(
                fileset_ident, actual_location
            )

            # Set caller context for credential vending
            if location_name:
                context = {
                    Credential.HTTP_HEADER_CURRENT_LOCATION_NAME: location_name,
                }
                caller_context: CallerContext = CallerContext(context)
                CallerContextHolder.set(caller_context)

            try:
                # Get credentials with client-side caching to avoid redundant REST calls
                credentials = self._get_credentials_with_cache(
                    fileset_ident, fileset, target_location_name
                )

                # Get the filesystem using the new path-based caching approach
                # This matches how Java GVFS caches by (scheme, authority, config)
                actual_fs = self._get_filesystem(
                    credentials,
                    fileset_props,
                    actual_location,
                    **self._kwargs,
                )

                self._create_fileset_location_if_needed(
                    fileset_props, actual_fs, actual_location
                )
                return actual_fs
            finally:
                CallerContextHolder.remove()

    def _create_fileset_location_if_needed(
        self,
        catalog_props: Dict[str, str],
        actual_fs: AbstractFileSystem,
        fileset_path: str,
    ):
        if not self._auto_create_location:
            return
        # If the server-side filesystem ops are disabled, the fileset directory may not exist. In
        # such case the operations like create, open, list files under this directory will fail.
        # So we need to check the existence of the fileset directory beforehand.
        fs_ops_disabled = catalog_props.get("disable-filesystem-ops", "false")
        if fs_ops_disabled.lower() == "true":
            if not actual_fs.exists(fileset_path):
                actual_fs.makedir(fileset_path, create_parents=True)
                logger.info(
                    "Automatically created a directory for fileset path: %s when "
                    "disable-filesystem-ops sets to true in the server side",
                    fileset_path,
                )

    def _get_actual_file_path(
        self, gvfs_path: str, location_name: str, operation: FilesetDataOperation
    ) -> str:
        """Get the actual file path by the given virtual path and location name.
        :param gvfs_path: The gvfs path
        :param location_name: The location name
        :param operation: The data operation
        :return: The actual file path
        """
        processed_virtual_path: str = self._pre_process_path(gvfs_path)
        identifier: NameIdentifier = extract_identifier(
            self._metalake, processed_virtual_path
        )
        catalog_ident: NameIdentifier = NameIdentifier.of(
            self._metalake, identifier.namespace().level(1)
        )
        fileset_catalog = self._get_fileset_catalog(catalog_ident).as_fileset_catalog()

        sub_path: str = get_sub_path_from_virtual_path(
            identifier, processed_virtual_path
        )
        context = {
            FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION: operation.name,
            FilesetAuditConstants.HTTP_HEADER_INTERNAL_CLIENT_TYPE: InternalClientType.PYTHON_GVFS.name,
        }
        caller_context: CallerContext = CallerContext(context)
        CallerContextHolder.set(caller_context)

        return fileset_catalog.get_file_location(
            NameIdentifier.of(identifier.namespace().level(2), identifier.name()),
            sub_path,
            location_name,
        )

    def _file_system_expired(self, expire_time: int):
        return expire_time <= time.time() * 1000

    def _calculate_credential_expire_time(self, credential_expire_time_ms: int) -> int:
        """Calculate the local cache expiration time for a credential.

        Uses the same ratio-based calculation as the filesystem cache:
        current_time + (credential_remaining_time * ratio)

        :param credential_expire_time_ms: The credential's expiry time in epoch ms
        :return: The local cache expiration time in epoch ms
        """
        if credential_expire_time_ms <= 0:
            return TIME_WITHOUT_EXPIRATION

        ratio = float(
            self._options.get(
                GVFSConfig.GVFS_FILESYSTEM_CREDENTIAL_EXPIRED_TIME_RATIO,
                GVFSConfig.DEFAULT_CREDENTIAL_EXPIRED_TIME_RATIO,
            )
            if self._options
            else GVFSConfig.DEFAULT_CREDENTIAL_EXPIRED_TIME_RATIO
        )
        now_ms = time.time() * 1000
        return int(now_ms + (credential_expire_time_ms - now_ms) * ratio)

    def _get_credentials_with_cache(
        self,
        fileset_ident: NameIdentifier,
        fileset: Fileset,
        target_location_name: str,
    ) -> Optional[List[Credential]]:
        """Get credentials with client-side caching to avoid redundant REST calls.

        Implements lazy refresh: returns cached credentials if not expired,
        otherwise fetches new credentials from the server.

        :param fileset_ident: The fileset identifier
        :param fileset: The fileset object
        :param target_location_name: The resolved location name
        :return: List of credentials, or None if credential vending is disabled
        """
        if not self._enable_credential_vending:
            return None

        cache_key = (fileset_ident, target_location_name)

        # Fast path: read lock, check cache
        read_lock = self._credential_cache_lock.gen_rlock()
        try:
            read_lock.acquire()
            cache_value = self._credential_cache.get(cache_key)
            if cache_value is not None:
                expire_time, cached_credentials = cache_value
                if not self._file_system_expired(expire_time):
                    return cached_credentials
        finally:
            read_lock.release()

        # Slow path: write lock, double-check, then fetch
        write_lock = self._credential_cache_lock.gen_wlock()
        try:
            write_lock.acquire()
            # Double-check after acquiring write lock
            cache_value = self._credential_cache.get(cache_key)
            if cache_value is not None:
                expire_time, cached_credentials = cache_value
                if not self._file_system_expired(expire_time):
                    return cached_credentials

            # Fetch fresh credentials from server
            fresh_credentials = fileset.support_credentials().get_credentials()

            if fresh_credentials:
                expirable = [
                    c.expire_time_in_ms()
                    for c in fresh_credentials
                    if c.expire_time_in_ms() > 0
                ]
                if expirable:
                    earliest_expire_ms = min(expirable)
                    expire_time = self._calculate_credential_expire_time(
                        earliest_expire_ms
                    )
                else:
                    expire_time = TIME_WITHOUT_EXPIRATION
            else:
                expire_time = TIME_WITHOUT_EXPIRATION

            self._credential_cache[cache_key] = (expire_time, fresh_credentials)
            return fresh_credentials
        finally:
            write_lock.release()

    def _get_filesystem(
        self,
        credentials: Optional[List[Credential]],
        fileset_props: Dict[str, str],
        actual_path: str,
        **kwargs,
    ) -> AbstractFileSystem:
        """
        Get the filesystem for the given actual path and configuration.

        This method implements filesystem-level caching based on (scheme, authority, config),
        matching how Hadoop HDFS client caches FileSystem instances and how fsspec caches
        filesystem instances. Multiple filesets pointing to the same storage backend with
        the same configuration will share the same filesystem instance.

        :param credentials: The credentials for accessing the filesystem
        :param fileset_props: The fileset properties
        :param actual_path: The actual file path (e.g., 's3://bucket/path', 'gs://bucket/path')
        :param kwargs: Additional keyword arguments
        :return: The filesystem instance
        """
        # Parse the actual path to extract scheme and authority
        # This matches how fsspec and Hadoop cache filesystem instances
        parsed_uri = urlparse(actual_path)
        scheme = parsed_uri.scheme if parsed_uri.scheme else "file"
        authority = parsed_uri.netloc if parsed_uri.netloc else None

        # Create cache key based on filesystem parameters (not fileset identity)
        # This allows multiple filesets pointing to the same storage to share
        # the same filesystem instance
        cache_key = FileSystemCacheKey(
            scheme, authority, credentials, fileset_props, kwargs
        )

        # Try to get from cache with read lock
        read_lock = self._cache_lock.gen_rlock()
        try:
            read_lock.acquire()
            cache_value: Tuple[int, AbstractFileSystem] = self._filesystem_cache.get(
                cache_key
            )
            if cache_value is not None:
                if not self._file_system_expired(cache_value[0]):
                    return cache_value[1]
        finally:
            read_lock.release()

        # Not in cache or expired, create new filesystem with write lock
        write_lock = self._cache_lock.gen_wlock()
        try:
            write_lock.acquire()
            # Double-check after acquiring write lock
            cache_value: Tuple[int, AbstractFileSystem] = self._filesystem_cache.get(
                cache_key
            )
            if cache_value is not None:
                if not self._file_system_expired(cache_value[0]):
                    return cache_value[1]

            # Create new filesystem instance
            new_cache_value = get_storage_handler_by_path(
                actual_path
            ).get_filesystem_with_expiration(
                credentials,
                fileset_props,
                actual_path,
                **kwargs,
            )
            self._filesystem_cache[cache_key] = new_cache_value
            return new_cache_value[1]
        finally:
            write_lock.release()

    def _open_operation_scope(self):
        return _OperationScope(self._scope_local)

    def _load_catalog(self, catalog_ident: NameIdentifier):
        scope = getattr(self._scope_local, "scope", None)
        if scope is None:
            return self._get_gravitino_client().load_catalog(catalog_ident.name())
        catalog = scope.catalogs.get(catalog_ident)
        if catalog is None:
            catalog = self._get_gravitino_client().load_catalog(catalog_ident.name())
            scope.catalogs[catalog_ident] = catalog
        return catalog

    def _load_fileset(self, fileset_ident: NameIdentifier, fileset_catalog):
        ident = NameIdentifier.of(
            fileset_ident.namespace().level(2), fileset_ident.name()
        )
        scope = getattr(self._scope_local, "scope", None)
        if scope is None:
            return fileset_catalog.load_fileset(ident)
        entry = scope.filesets.get(id(fileset_catalog))
        if entry is None:
            catalog_filesets: Dict[NameIdentifier, Fileset] = {}
            scope.filesets[id(fileset_catalog)] = (fileset_catalog, catalog_filesets)
        else:
            catalog_filesets = entry[1]
        fileset = catalog_filesets.get(fileset_ident)
        if fileset is None:
            fileset = fileset_catalog.load_fileset(ident)
            catalog_filesets[fileset_ident] = fileset
        return fileset

    def _get_fileset_catalog(self, catalog_ident: NameIdentifier):
        if not self._enable_fileset_metadata_cache:
            return self._load_catalog(catalog_ident)

        read_lock = self._catalog_cache_lock.gen_rlock()
        try:
            read_lock.acquire()
            cache_value: FilesetCatalog = self._catalog_cache.get(catalog_ident)
            if cache_value is not None:
                return cache_value
        finally:
            read_lock.release()

        write_lock = self._catalog_cache_lock.gen_wlock()
        try:
            write_lock.acquire()
            cache_value: FilesetCatalog = self._catalog_cache.get(catalog_ident)
            if cache_value is not None:
                return cache_value
            catalog = self._get_gravitino_client().load_catalog(catalog_ident.name())
            self._catalog_cache[catalog_ident] = catalog
            return catalog
        finally:
            write_lock.release()

    def _get_fileset(self, fileset_ident: NameIdentifier):
        if not self._enable_fileset_metadata_cache:
            catalog_ident: NameIdentifier = NameIdentifier.of(
                fileset_ident.namespace().level(0), fileset_ident.namespace().level(1)
            )
            catalog: FilesetCatalog = self._get_fileset_catalog(catalog_ident)
            return self._load_fileset(fileset_ident, catalog.as_fileset_catalog())

        read_lock = self._fileset_cache_lock.gen_rlock()
        try:
            read_lock.acquire()
            cache_value: Fileset = self._fileset_cache.get(fileset_ident)
            if cache_value is not None:
                return cache_value
        finally:
            read_lock.release()

        write_lock = self._fileset_cache_lock.gen_wlock()
        try:
            write_lock.acquire()
            cache_value: Fileset = self._fileset_cache.get(fileset_ident)
            if cache_value is not None:
                return cache_value

            catalog_ident: NameIdentifier = NameIdentifier.of(
                fileset_ident.namespace().level(0), fileset_ident.namespace().level(1)
            )
            catalog: FilesetCatalog = self._get_fileset_catalog(catalog_ident)
            fileset = catalog.as_fileset_catalog().load_fileset(
                NameIdentifier.of(
                    fileset_ident.namespace().level(2), fileset_ident.name()
                )
            )
            self._fileset_cache[fileset_ident] = fileset
            return fileset
        finally:
            write_lock.release()

    def _get_fileset_schema(self, schema_ident: NameIdentifier):
        """Get the schema by the schema identifier from the cache or load it from the server if the cache is disabled.
        :param schema_ident: The schema identifier
        :return: The schema
        """
        if not self._enable_fileset_metadata_cache:
            catalog_ident: NameIdentifier = NameIdentifier.of(
                schema_ident.namespace().level(0), schema_ident.namespace().level(1)
            )
            catalog: FilesetCatalog = self._get_fileset_catalog(catalog_ident)
            return catalog.as_schemas().load_schema(schema_ident.name())

        read_lock = self._schema_cache_lock.gen_rlock()
        try:
            read_lock.acquire()
            cache_value: Schema = self._schema_cache.get(schema_ident)
            if cache_value is not None:
                return cache_value
        finally:
            read_lock.release()

        write_lock = self._schema_cache_lock.gen_wlock()
        try:
            write_lock.acquire()
            cache_value: Schema = self._schema_cache.get(schema_ident)
            if cache_value is not None:
                return cache_value

            catalog_ident: NameIdentifier = NameIdentifier.of(
                schema_ident.namespace().level(0), schema_ident.namespace().level(1)
            )
            catalog: FilesetCatalog = self._get_fileset_catalog(catalog_ident)
            schema = catalog.as_schemas().load_schema(schema_ident.name())
            self._schema_cache[schema_ident] = schema
            return schema
        finally:
            write_lock.release()

    def _get_base_location(self, actual_location: str) -> str:
        """Get the base location (scheme + authority) from the actual location path.
        :param actual_location: The actual location path (e.g., 's3://bucket/path')
        :return: The base location (e.g., 's3://bucket')
        """
        parsed_uri = urlparse(actual_location)
        scheme = parsed_uri.scheme if parsed_uri.scheme else "file"
        authority = parsed_uri.netloc if parsed_uri.netloc else ""
        return f"{scheme}://{authority}"

    def _get_user_defined_configs(self, path: str) -> Dict[str, str]:
        """Get user defined configurations for a specific path based on the path's base location
        (scheme://authority).

        The logic:
        1. Extract baseLocation (scheme://authority) from the given path
        2. Find config entries like "fs_path_config_<name> = <base_location>" where the
           base_location matches the extracted baseLocation
        3. Extract the name from the matching entry
        4. Then find all config entries with prefix "fs_path_config_<name>_" and extract properties

        Example:
          fs_path_config_cluster1 = s3://bucket1
          fs_path_config_cluster1_aws-access-key = XXX1
          fs_path_config_cluster1_aws-secret-key = XXX2
          If path is "s3://bucket1/path/fileset1", then baseLocation is "s3://bucket1",
          cluster1 matches and we extract:
          - aws-access-key = XXX1
          - aws-secret-key = XXX2

        :param path: The path to extract configurations for (e.g., 's3://bucket/path/to/file')
        :return: A map of configuration properties for the given path
        """
        properties: Dict[str, str] = {}
        if not path:
            return properties

        base_location = self._get_base_location(path)
        location_name = None
        config_prefix = GVFSConfig.FS_GRAVITINO_PATH_CONFIG_PREFIX

        # First pass: find the location name by matching baseLocation
        # Look for entries like "fs_path_config_<name> = <base_location>"
        # The key format should be exactly "fs_path_config_<name>" (no underscore after name)
        if self._options:
            for key, value in self._options.items():
                if not key.startswith(config_prefix):
                    continue

                suffix = key[len(config_prefix) :]
                # Check if this is a location definition (no underscore after the name)
                # Format: "fs_path_config_<name>" (not "fs_path_config_<name>_<property>")
                if "_" not in suffix and suffix and value:
                    # This is a location definition: "fs_path_config_<name>"
                    # Extract baseLocation from the value and compare with the path's baseLocation
                    config_base_location = self._get_base_location(value)
                    if base_location == config_base_location:
                        location_name = suffix
                        break

        # Second pass: extract all properties for the matched location name
        if location_name:
            property_prefix = config_prefix + location_name + "_"
            if self._options:
                for key, value in self._options.items():
                    # Check if this key is a property for the matched location
                    # e.g., "fs_path_config_cluster1_aws-ak" matches prefix "fs_path_config_cluster1_"
                    if key.startswith(property_prefix):
                        # Extract the property name after the location prefix
                        # e.g., "fs_path_config_cluster1_aws-ak" -> "aws-ak"
                        property_name = key[len(property_prefix) :]
                        if property_name:
                            properties[property_name] = value

        return properties
