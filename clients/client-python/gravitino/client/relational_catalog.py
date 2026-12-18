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

from contextlib import suppress
import json
from typing import Final, List, Optional, overload

from gravitino.api.authorization.privileges import Privilege
from gravitino.api.catalog import Catalog
from gravitino.api.credential.credential import Credential
from gravitino.api.credential.supports_credentials import SupportsCredentials
from gravitino.api.secret.supports_secrets import SupportsSecrets
from gravitino.api.rel.column import Column
from gravitino.api.rel.expressions.distributions.distribution import Distribution
from gravitino.api.rel.expressions.sorts.sort_order import SortOrder
from gravitino.api.rel.expressions.transforms.transform import Transform
from gravitino.api.rel.indexes.index import Index
from gravitino.api.rel.representation import Representation
from gravitino.api.rel.table import Table
from gravitino.api.rel.table_catalog import TableCatalog
from gravitino.api.rel.view import View
from gravitino.api.rel.view_catalog import ViewCatalog
from gravitino.api.rel.view_change import (
    RemoveProperty,
    RenameView,
    ReplaceView,
    SetProperty,
    ViewChange,
)
from gravitino.api.semantic.semantic_model_catalog import SemanticModelCatalog
from gravitino.client.base_schema_catalog import BaseSchemaCatalog
from gravitino.client.generic_view import GenericView
from gravitino.client.relational_table import RelationalTable
from gravitino.client.semantic_model_catalog_operations import (
    SemanticModelCatalogOperations,
)
from gravitino.dto.audit_dto import AuditDTO
from gravitino.dto.rel.distribution_dto import DistributionDTO
from gravitino.dto.requests.table_create_request import TableCreateRequest
from gravitino.dto.requests.table_updates_request import TableUpdatesRequest
from gravitino.dto.requests.view_create_request import ViewCreateRequest
from gravitino.dto.requests.view_update_request import (
    ViewUpdateRequest,
    ViewUpdateRequestBase,
)
from gravitino.dto.requests.view_updates_request import ViewUpdatesRequest
from gravitino.dto.responses.base_response import BaseResponse
from gravitino.dto.responses.drop_response import DropResponse
from gravitino.dto.responses.entity_list_response import EntityListResponse
from gravitino.dto.responses.table_response import TableResponse
from gravitino.dto.responses.view_response import ViewResponse
from gravitino.dto.util.dto_converters import DTOConverters
from gravitino.exceptions.base import (
    IllegalArgumentException,
    NoSuchSchemaException,
    NoSuchTableException,
)
from gravitino.exceptions.handlers.table_error_handler import TABLE_ERROR_HANDLER
from gravitino.exceptions.handlers.view_error_handler import VIEW_ERROR_HANDLER
from gravitino.name_identifier import NameIdentifier
from gravitino.namespace import Namespace
from gravitino.rest.rest_utils import encode_string
from gravitino.utils import HTTPClient
from gravitino.utils.precondition import Precondition


class RelationalCatalog(
    BaseSchemaCatalog,
    TableCatalog,
    ViewCatalog,
    SupportsSecrets,
    SupportsCredentials,
):  # pylint: disable=too-many-ancestors
    """Relational catalog is a catalog implementation

    The `RelationalCatalog` supports relational metadata operations such as listing,
    creating, updating, and deleting schemas, tables, and views. A relational catalog
    belongs to a metalake.
    """

    PRIVILEGES: Final[str] = "privileges"
    METADATA_ONLY: Final[str] = "metadataOnly"

    def __init__(
        self,
        catalog_namespace: Namespace,
        name: str,
        catalog_type: Catalog.Type,
        provider: str,
        audit: AuditDTO,
        rest_client: HTTPClient,
        comment: Optional[str] = None,
        properties: Optional[dict[str, str]] = None,
    ):
        super().__init__(
            catalog_namespace,
            name,
            catalog_type,
            provider,
            comment,
            properties,
            audit,
            rest_client,
        )
        self._semantic_model_operations = SemanticModelCatalogOperations(
            rest_client, catalog_namespace, name
        )

    def supports_credentials(self) -> SupportsCredentials:
        return self

    def support_credentials(self) -> SupportsCredentials:
        """Deprecated alias for supports_credentials."""
        return self.supports_credentials()

    def get_credentials(self) -> List[Credential]:
        return self._object_credential_operations.get_credentials()

    def supports_secrets(self) -> SupportsSecrets:
        return self

    def support_secrets(self) -> SupportsSecrets:
        """Deprecated alias for supports_secrets."""
        return self.supports_secrets()

    def as_table_catalog(self) -> TableCatalog:
        """Return this relational catalog as a :class:`TableCatalog`.

        This method returns ``self`` to provide access to table-related
        operations defined by the :class:`TableCatalog` interface.

        Returns:
            TableCatalog: The current catalog instance as a ``TableCatalog``.
        """
        return self

    def as_view_catalog(self) -> ViewCatalog:
        """Return this relational catalog as a :class:`ViewCatalog`.

        This method returns ``self`` to provide access to view-related
        operations defined by the :class:`ViewCatalog` interface.

        Returns:
            ViewCatalog: The current catalog instance as a ``ViewCatalog``.
        """
        return self

    def as_semantic_model_catalog(self) -> SemanticModelCatalog:
        """Return this relational catalog as a :class:`SemanticModelCatalog`.

        Semantic Models are always managed by Gravitino, so this support does not
        depend on whether the underlying connector implements a semantic-model
        capability.

        Returns:
            SemanticModelCatalog: The Semantic Model operations of this catalog.
        """
        return self._semantic_model_operations

    def _get_entity_full_namespace(self, entity_namespace: Namespace) -> Namespace:
        """Get the full namespace of an entity with the given short namespace.

        Args:
            entity_namespace (Namespace): The entity's short namespace, which is the schema name.

        Returns:
            Namespace: full namespace of the entity, which is "metalake.catalog.schema" format.
        """
        return Namespace.of(
            self._catalog_namespace.level(0),
            self._name,
            entity_namespace.level(0),
        )

    def _check_table_name_identifier(self, identifier: NameIdentifier) -> None:
        """Check whether the `NameIdentifier` of a table is valid.

        Args:
            identifier (NameIdentifier):
                The NameIdentifier to check, which should be "schema.table" format.

        Raises:
            IllegalNameIdentifierException: If the Namespace is not valid.
        """
        NameIdentifier.check(identifier is not None, "NameIdentifier must not be null")
        NameIdentifier.check(
            identifier.name() is not None and identifier.name() != "",
            "NameIdentifier name must not be empty",
        )
        self._check_table_namespace(identifier.namespace())

    def _check_table_namespace(self, namespace: Namespace) -> None:
        """Check whether the namespace of a table is valid, which should be "schema".

        Args:
            namespace (Namespace): The namespace to check.

        Raises:
            IllegalNamespaceException: If the Namespace is not valid.
        """
        Namespace.check(
            namespace is not None and namespace.length() == 1,
            f"Table namespace must be non-null and have 1 level, the input namespace is {namespace}",
        )

    def _check_full_schema_namespace(
        self, namespace: Namespace, entity_type: str
    ) -> None:
        Namespace.check(
            namespace is not None and namespace.length() == 3,
            (
                f"{entity_type} full namespace must be non-null and have 3 levels "
                f'in the format "metalake.catalog.schema", the input namespace is {namespace}'
            ),
        )

    def _format_table_request_path(self, ns: Namespace) -> str:
        self._check_full_schema_namespace(ns, "Table")
        schema_ns = Namespace.of(ns.level(0), ns.level(1))
        return (
            f"{BaseSchemaCatalog.format_schema_request_path(schema_ns)}"
            f"/{encode_string(ns.level(2))}"
            "/tables"
        )

    def _check_view_name_identifier(self, identifier: NameIdentifier) -> None:
        """Check whether the `NameIdentifier` of a view is valid.

        Args:
            identifier (NameIdentifier):
                The NameIdentifier to check, which should be "schema.view" format.

        Raises:
            IllegalNameIdentifierException: If the Namespace is not valid.
        """
        NameIdentifier.check(identifier is not None, "NameIdentifier must not be null")
        NameIdentifier.check(
            identifier.name() is not None and identifier.name() != "",
            "NameIdentifier name must not be empty",
        )
        self._check_view_namespace(identifier.namespace())

    def _check_view_namespace(self, namespace: Namespace) -> None:
        """Check whether the namespace of a view is valid, which should be "schema".

        Args:
            namespace (Namespace): The namespace to check.

        Raises:
            IllegalNamespaceException: If the Namespace is not valid.
        """
        Namespace.check(
            namespace is not None and namespace.length() == 1,
            f"View namespace must be non-null and have 1 level, the input namespace is {namespace}",
        )

    def _format_view_request_path(self, ns: Namespace) -> str:
        self._check_full_schema_namespace(ns, "View")
        schema_ns = Namespace.of(ns.level(0), ns.level(1))
        return (
            f"{BaseSchemaCatalog.format_schema_request_path(schema_ns)}"
            f"/{encode_string(ns.level(2))}"
            "/views"
        )

    def create_table(
        self,
        identifier: NameIdentifier,
        columns: list[Column],
        comment: Optional[str] = None,
        properties: Optional[dict[str, str]] = None,
        partitioning: Optional[list[Transform]] = None,
        distribution: Optional[Distribution] = None,
        sort_orders: Optional[list[SortOrder]] = None,
        indexes: Optional[list[Index]] = None,
    ) -> Table:
        self._check_table_name_identifier(identifier)
        req = TableCreateRequest(
            _name=identifier.name(),
            _columns=DTOConverters.to_dtos(columns),
            _comment=comment,
            _properties=properties,
            _sort_orders=DTOConverters.to_dtos(sort_orders),
            _distribution=(
                DTOConverters.to_dto(distribution)
                if distribution is not None
                else DistributionDTO.NONE
            ),
            _partitioning=DTOConverters.to_dtos(partitioning),
            _indexes=DTOConverters.to_dtos(indexes),
        )
        req.validate()
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        resp = self.rest_client.post(
            self._format_table_request_path(full_namespace),
            json=req,
            error_handler=TABLE_ERROR_HANDLER,
        )
        table_resp = TableResponse.from_json(resp.body, infer_missing=True)
        table_resp.validate()
        return RelationalTable(full_namespace, table_resp.table(), self.rest_client)

    def list_tables(self, namespace: Namespace) -> list[NameIdentifier]:
        self._check_table_namespace(namespace)
        full_namespace = self._get_entity_full_namespace(namespace)
        resp = self.rest_client.get(
            self._format_table_request_path(full_namespace),
            error_handler=TABLE_ERROR_HANDLER,
        )
        entity_list_resp = EntityListResponse.from_json(resp.body, infer_missing=True)
        entity_list_resp.validate()
        return [
            NameIdentifier.of(ident.namespace().level(2), ident.name())
            for ident in entity_list_resp.identifiers()
        ]

    @overload
    def load_table(self, identifier: NameIdentifier) -> Table: ...

    @overload
    def load_table(  # pylint: disable=arguments-differ
        self, identifier: NameIdentifier, required_privilege_names: set[Privilege.Name]
    ) -> Table: ...

    def load_table(
        self,
        identifier: NameIdentifier,
        required_privilege_names: Optional[set[Privilege.Name]] = None,
    ) -> Table:
        self._check_table_name_identifier(identifier)
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        query_params = (
            {
                RelationalCatalog.PRIVILEGES: ",".join(
                    sorted(priv.name for priv in required_privilege_names)
                )
            }
            if required_privilege_names
            else None
        )

        resp = self.rest_client.get(
            f"{self._format_table_request_path(full_namespace)}"
            f"/{encode_string(identifier.name())}",
            params=query_params,
            error_handler=TABLE_ERROR_HANDLER,
        )
        table_resp = TableResponse.from_json(resp.body, infer_missing=True)
        table_resp.validate()
        return RelationalTable(full_namespace, table_resp.table(), self.rest_client)

    def table_exists(self, identifier: NameIdentifier) -> bool:
        """Check if a table exists by requesting stored metadata only.

        Args:
            identifier (NameIdentifier): A table identifier in "schema.table" format.

        Returns:
            bool: `True` if the table exists, `False` if the table or its schema does not exist.
        """
        self._check_table_name_identifier(identifier)
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        with suppress(NoSuchTableException, NoSuchSchemaException):
            resp = self.rest_client.get(
                f"{self._format_table_request_path(full_namespace)}"
                f"/{encode_string(identifier.name())}",
                params={RelationalCatalog.METADATA_ONLY: "true"},
                error_handler=TABLE_ERROR_HANDLER,
            )
            BaseResponse.from_json(resp.body, infer_missing=True).validate()
            payload = json.loads(resp.body)
            table = payload.get("table") if isinstance(payload, dict) else None
            Precondition.check_argument(
                isinstance(table, dict) and bool(table.get("name")),
                "table 'name' must not be null and empty",
            )
            return True
        return False

    def drop_table(self, identifier: NameIdentifier) -> bool:
        """Drop the table with specified identifier.

        Args:
            identifier (NameIdentifier):
                The identifier of the table, which should be "schema.table" format.

        Returns:
            bool:
                `True` if the table is dropped successfully, `False` if the table does not exist.
        """

        return self._drop_table(identifier, purge=False)

    def alter_table(self, identifier: NameIdentifier, *changes) -> Table:
        self._check_table_name_identifier(identifier)
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        updates_request = TableUpdatesRequest(
            updates=[
                DTOConverters.to_table_update_request(change) for change in changes
            ]
        )
        updates_request.validate()
        resp = self.rest_client.put(
            f"{self._format_table_request_path(full_namespace)}"
            f"/{encode_string(identifier.name())}",
            json=updates_request,
            error_handler=TABLE_ERROR_HANDLER,
        )
        table_resp = TableResponse.from_json(resp.body, infer_missing=True)
        table_resp.validate()
        return RelationalTable(full_namespace, table_resp.table(), self.rest_client)

    def purge_table(self, identifier: NameIdentifier) -> bool:
        """Purge the table with specified identifier.

        Args:
            identifier (NameIdentifier):
                The identifier of the table, which should be "schema.table" format.

        Returns:
            bool:
                `True` if the table is purged successfully, `False` if the table does not exist.
        """
        return self._drop_table(identifier, purge=True)

    def _drop_table(self, identifier: NameIdentifier, purge: bool) -> bool:
        self._check_table_name_identifier(identifier)
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        resp = self.rest_client.delete(
            f"{self._format_table_request_path(full_namespace)}"
            f"/{encode_string(identifier.name())}",
            error_handler=TABLE_ERROR_HANDLER,
            params={"purge": "true"} if purge else None,
        )
        drop_resp = DropResponse.from_json(resp.body, infer_missing=True)
        drop_resp.validate()
        return drop_resp.dropped()

    def list_views(self, namespace: Namespace) -> list[NameIdentifier]:
        self._check_view_namespace(namespace)
        full_namespace = self._get_entity_full_namespace(namespace)
        resp = self.rest_client.get(
            self._format_view_request_path(full_namespace),
            error_handler=VIEW_ERROR_HANDLER,
        )
        entity_list_resp = EntityListResponse.from_json(resp.body, infer_missing=True)
        entity_list_resp.validate()
        return [
            NameIdentifier.of(ident.namespace().level(2), ident.name())
            for ident in entity_list_resp.identifiers()
        ]

    def load_view(self, identifier: NameIdentifier) -> View:
        self._check_view_name_identifier(identifier)
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        resp = self.rest_client.get(
            f"{self._format_view_request_path(full_namespace)}"
            f"/{encode_string(identifier.name())}",
            error_handler=VIEW_ERROR_HANDLER,
        )
        view_resp = ViewResponse.from_json(resp.body, infer_missing=True)
        view_resp.validate()
        return GenericView(view_resp.view(), self.rest_client, full_namespace)

    def create_view(
        self,
        identifier: NameIdentifier,
        columns: list[Column],
        representations: list[Representation],
        comment: Optional[str] = None,
        default_catalog: Optional[str] = None,
        default_schema: Optional[str] = None,
        properties: Optional[dict[str, str]] = None,
    ) -> View:
        self._check_view_name_identifier(identifier)
        req = ViewCreateRequest(
            _name=identifier.name(),
            _columns=DTOConverters.to_dtos(columns),
            _representations=DTOConverters.to_dtos(representations),
            _comment=comment,
            _default_catalog=default_catalog,
            _default_schema=default_schema,
            _properties=properties,
        )
        req.validate()
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        resp = self.rest_client.post(
            self._format_view_request_path(full_namespace),
            json=req,
            error_handler=VIEW_ERROR_HANDLER,
        )
        view_resp = ViewResponse.from_json(resp.body, infer_missing=True)
        view_resp.validate()
        return GenericView(view_resp.view(), self.rest_client, full_namespace)

    def alter_view(self, identifier: NameIdentifier, *changes: ViewChange) -> View:
        self._check_view_name_identifier(identifier)
        updates_request = ViewUpdatesRequest(
            _updates=[self._to_view_update_request(change) for change in changes]
        )
        updates_request.validate()
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        resp = self.rest_client.put(
            f"{self._format_view_request_path(full_namespace)}"
            f"/{encode_string(identifier.name())}",
            json=updates_request,
            error_handler=VIEW_ERROR_HANDLER,
        )
        view_resp = ViewResponse.from_json(resp.body, infer_missing=True)
        view_resp.validate()
        return GenericView(view_resp.view(), self.rest_client, full_namespace)

    def drop_view(self, identifier: NameIdentifier) -> bool:
        self._check_view_name_identifier(identifier)
        full_namespace = self._get_entity_full_namespace(identifier.namespace())
        resp = self.rest_client.delete(
            f"{self._format_view_request_path(full_namespace)}"
            f"/{encode_string(identifier.name())}",
            error_handler=VIEW_ERROR_HANDLER,
        )
        drop_resp = DropResponse.from_json(resp.body, infer_missing=True)
        drop_resp.validate()
        return drop_resp.dropped()

    @staticmethod
    def _to_view_update_request(change: ViewChange) -> ViewUpdateRequestBase:
        if isinstance(change, RenameView):
            return ViewUpdateRequest.RenameViewRequest(_new_name=change.new_name())

        if isinstance(change, SetProperty):
            return ViewUpdateRequest.SetViewPropertyRequest(
                _property=change.property(), _value=change.value()
            )

        if isinstance(change, RemoveProperty):
            return ViewUpdateRequest.RemoveViewPropertyRequest(
                _property=change.property()
            )

        if isinstance(change, ReplaceView):
            return ViewUpdateRequest.ReplaceViewRequest(
                _columns=DTOConverters.to_dtos(change.columns()),
                _representations=DTOConverters.to_dtos(change.representations()),
                _default_catalog=change.default_catalog(),
                _default_schema=change.default_schema(),
                _comment=change.comment(),
            )

        raise IllegalArgumentException(
            f"Unknown change type: {change.__class__.__name__}"
        )
