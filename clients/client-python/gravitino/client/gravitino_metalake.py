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
from collections.abc import Sequence
from types import MappingProxyType
from typing import Dict, List, Mapping, Optional

from gravitino.api.authorization.group import Group
from gravitino.api.authorization.owner import Owner
from gravitino.api.authorization.privileges import Privilege
from gravitino.api.authorization.role import Role
from gravitino.api.authorization.securable_objects import SecurableObject
from gravitino.api.authorization.supports_roles import SupportsRoles
from gravitino.api.authorization.user import User
from gravitino.api.domain.domain import Domain
from gravitino.api.domain.domain_change import DomainChangeVariant
from gravitino.api.domain.domain_operations import DomainOperations
from gravitino.api.glossary.glossary_operations import GlossaryOperations
from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_binding import TermBinding
from gravitino.api.glossary.term_change import TermChangeVariant
from gravitino.api.glossary.term_spec import TermSpec
from gravitino.api.kb.article_operations import KnowledgeBaseArticleOperations
from gravitino.client.generic_domain import GenericDomain
from gravitino.client.generic_glossary_term import GenericGlossaryTerm
from gravitino.client.article_operations import ArticleOperations
from gravitino.dto.requests.domain_create_request import (
    BackingTagCreate,
    DomainCreateRequest,
)
from gravitino.dto.requests.domain_updates_request import DomainUpdatesRequest
from gravitino.dto.requests.term_create_request import TermCreateRequest
from gravitino.dto.requests.term_updates_request import TermUpdatesRequest
from gravitino.dto.responses.domain_response import (
    DomainListResponse,
    DomainNamesListResponse,
    DomainResponse,
)
from gravitino.dto.responses.term_response import (
    TermBindingListResponse,
    TermListResponse,
    TermNamesListResponse,
    TermResponse,
    TermRevisionListResponse,
    TermTreeResponse,
)
from gravitino.exceptions.handlers.domain_error_handler import DOMAIN_ERROR_HANDLER
from gravitino.exceptions.handlers.glossary_error_handler import (
    GLOSSARY_ERROR_HANDLER,
)
from gravitino.api.catalog import Catalog
from gravitino.api.catalog_change import CatalogChange
from gravitino.api.job.job_handle import JobHandle
from gravitino.api.job.job_template import JobTemplate
from gravitino.api.job.job_template_change import JobTemplateChange
from gravitino.api.job.supports_jobs import SupportsJobs
from gravitino.api.metadata_object import MetadataObject
from gravitino.api.metadata_objects import MetadataObjects
from gravitino.api.policy.policy import Policy
from gravitino.api.policy.policy_association_selector import (
    AllValuesSelector,
    PolicyAssociationSelector,
)
from gravitino.api.policy.policy_change import PolicyChange
from gravitino.api.policy.policy_content import PolicyContent
from gravitino.api.policy.policy_operations import PolicyOperations
from gravitino.api.policy.policy_tag_association import PolicyTagAssociation
from gravitino.api.secret import SecretBinding, SecretReference
from gravitino.api.secret.supports_secrets import SupportsSecrets
from gravitino.api.tag.tag import Tag
from gravitino.api.tag.tag_operations import TagOperations
from gravitino.client.dto_converters import DTOConverters
from gravitino.client.generic_job_handle import GenericJobHandle
from gravitino.client.generic_policy import GenericPolicy
from gravitino.client.generic_policy_tag_association import (
    GenericPolicyTagAssociation,
)
from gravitino.client.generic_tag import GenericTag
from gravitino.client.metadata_object_role_operations import (
    MetadataObjectRoleOperations,
)
from gravitino.client.metadata_object_secret_operations import (
    MetadataObjectSecretOperations,
)
from gravitino.dto.metalake_dto import MetalakeDTO
from gravitino.dto.requests.catalog_create_request import CatalogCreateRequest
from gravitino.dto.requests.catalog_set_request import CatalogSetRequest
from gravitino.dto.requests.catalog_updates_request import CatalogUpdatesRequest
from gravitino.dto.requests.job_run_request import JobRunRequest
from gravitino.dto.requests.job_template_register_request import (
    JobTemplateRegisterRequest,
)
from gravitino.dto.requests.job_template_updates_request import (
    JobTemplateUpdatesRequest,
)
from gravitino.dto.policy_dto import PolicyAssociationSelectorDTO
from gravitino.dto.requests.owner_set_request import OwnerSetRequest
from gravitino.dto.requests.policy_create_request import PolicyCreateRequest
from gravitino.dto.requests.policy_set_request import PolicySetRequest
from gravitino.dto.requests.policy_tag_add_request import PolicyTagAddRequest
from gravitino.dto.requests.policy_updates_request import PolicyUpdatesRequest
from gravitino.dto.requests.tag_create_request import TagCreateRequest
from gravitino.dto.requests.tag_updates_request import TagUpdatesRequest
from gravitino.dto.requests.user_add_request import UserAddRequest
from gravitino.dto.requests.group_add_request import GroupAddRequest
from gravitino.dto.requests.role_create_request import RoleCreateRequest
from gravitino.dto.requests.privilege_grant_request import PrivilegeGrantRequest
from gravitino.dto.requests.privilege_revoke_request import PrivilegeRevokeRequest
from gravitino.dto.requests.role_grant_request import RoleGrantRequest
from gravitino.dto.requests.role_revoke_request import RoleRevokeRequest
from gravitino.dto.responses.base_response import BaseResponse
from gravitino.dto.responses.catalog_list_response import CatalogListResponse
from gravitino.dto.responses.catalog_response import CatalogResponse
from gravitino.dto.responses.drop_response import DropResponse
from gravitino.dto.responses.entity_list_response import EntityListResponse
from gravitino.dto.responses.error_response import ErrorResponse
from gravitino.dto.responses.job_list_response import JobListResponse
from gravitino.dto.responses.job_response import JobResponse
from gravitino.dto.responses.job_template_list_response import JobTemplateListResponse
from gravitino.dto.responses.job_template_response import JobTemplateResponse
from gravitino.dto.responses.owner_response import OwnerResponse
from gravitino.dto.responses.policy_response import (
    PolicyForTagAssociationListResponse,
    PolicyListResponse,
    PolicyNameListResponse,
    PolicyResponse,
    PolicyTagAssociationResponse,
    TagForPolicyAssociationListResponse,
)
from gravitino.dto.responses.remove_response import RemoveResponse
from gravitino.dto.responses.set_response import SetResponse
from gravitino.dto.responses.tag_response import (
    TagListResponse,
    TagNamesListResponse,
    TagResponse,
)
from gravitino.dto.responses.user_response import (
    UserListResponse,
    UserNamesListResponse,
    UserResponse,
)
from gravitino.dto.responses.group_response import (
    GroupListResponse,
    GroupNamesListResponse,
    GroupResponse,
)
from gravitino.dto.responses.role_response import (
    RoleNamesListResponse,
    RoleResponse,
)
from gravitino.exceptions.handlers.catalog_error_handler import CATALOG_ERROR_HANDLER
from gravitino.exceptions.handlers.group_error_handler import GROUP_ERROR_HANDLER
from gravitino.exceptions.handlers.permission_error_handler import (
    PERMISSION_ERROR_HANDLER,
)
from gravitino.exceptions.handlers.role_error_handler import ROLE_ERROR_HANDLER
from gravitino.exceptions.handlers.job_error_handler import JOB_ERROR_HANDLER
from gravitino.exceptions.handlers.owner_error_handler import OWNER_ERROR_HANDLER
from gravitino.exceptions.handlers.policy_error_handler import POLICY_ERROR_HANDLER
from gravitino.exceptions.handlers.tag_error_handler import TAG_ERROR_HANDLER
from gravitino.exceptions.handlers.user_error_handler import USER_ERROR_HANDLER
from gravitino.rest.rest_utils import (
    domain_path,
    glossary_term_path,
    encode_metadata_object_name,
    encode_string,
)
from gravitino.name_identifier import NameIdentifier
from gravitino.api.ontology.ontology import Ontology
from gravitino.api.ontology.ontology_change import OntologyChange
from gravitino.client.ontology_operations import SupportsOntologies
from gravitino.utils.http_client import HTTPClient
from gravitino.utils.precondition import Precondition
from gravitino.utils.string_utils import StringUtils

logger = logging.getLogger(__name__)

_EMPTY_SECRET_BINDINGS: Mapping[str, SecretBinding] = MappingProxyType({})
_EMPTY_SECRET_REFERENCES: Mapping[str, SecretReference] = MappingProxyType({})


class GravitinoMetalake(
    MetalakeDTO,
    SupportsJobs,
    SupportsRoles,
    TagOperations,
    DomainOperations,
    GlossaryOperations,
    PolicyOperations,
    SupportsSecrets,
):  # pylint: disable=too-many-ancestors
    """
    Gravitino Metalake is the top-level metadata repository for users. It contains a list of catalogs
    as sub-level metadata collections. With GravitinoMetalake, users can list, create, load,
    alter and drop a catalog with specified identifier.
    """

    rest_client: HTTPClient

    API_METALAKES_CATALOGS_PATH = "api/metalakes/{}/catalogs/{}"
    API_METALAKES_JOB_TEMPLATES_PATH = "api/metalakes/{}/jobs/templates"
    API_METALAKES_JOB_RUNS_PATH = "api/metalakes/{}/jobs/runs"
    API_METALAKES_OWNERS_PATH = "api/metalakes/{}/owners/{}"
    API_METALAKES_TAG_PATH = "api/metalakes/{}/tags/{}"
    API_METALAKES_TAGS_PATH = "api/metalakes/{}/tags"
    API_METALAKES_POLICIES_PATH = "api/metalakes/{}/policies"
    API_METALAKES_POLICY_PATH = "api/metalakes/{}/policies/{}"
    API_METALAKES_POLICY_TAGS_PATH = "api/metalakes/{}/policies/{}/tags"
    API_METALAKES_TAG_POLICIES_PATH = "api/metalakes/{}/tags/{}/policies"
    API_METALAKES_TAG_POLICY_PATH = "api/metalakes/{}/tags/{}/policies/{}"

    # Authorization paths
    API_METALAKES_USERS_PATH = "api/metalakes/{}/users"
    API_METALAKES_USER_PATH = "api/metalakes/{}/users/{}"
    API_METALAKES_GROUPS_PATH = "api/metalakes/{}/groups"
    API_METALAKES_GROUP_PATH = "api/metalakes/{}/groups/{}"
    API_METALAKES_ROLES_PATH = "api/metalakes/{}/roles"
    API_METALAKES_ROLE_PATH = "api/metalakes/{}/roles/{}"
    API_PERMISSIONS_USER_GRANT_PATH = "api/metalakes/{}/permissions/users/{}/grant"
    API_PERMISSIONS_USER_REVOKE_PATH = "api/metalakes/{}/permissions/users/{}/revoke"
    API_PERMISSIONS_GROUP_GRANT_PATH = "api/metalakes/{}/permissions/groups/{}/grant"
    API_PERMISSIONS_GROUP_REVOKE_PATH = "api/metalakes/{}/permissions/groups/{}/revoke"
    API_PERMISSIONS_ROLE_GRANT_PATH = (
        "api/metalakes/{}/permissions/roles/{}/{}/{}/grant"
    )
    API_PERMISSIONS_ROLE_REVOKE_PATH = (
        "api/metalakes/{}/permissions/roles/{}/{}/{}/revoke"
    )

    def __init__(self, metalake: MetalakeDTO = None, client: HTTPClient = None):
        super().__init__(
            _name=metalake.name(),
            _comment=metalake.comment(),
            _properties=metalake.properties(),
            _audit=metalake.audit_info(),
        )
        self.rest_client = client
        self._ontology_operations = SupportsOntologies(client, self.name())
        metalake_object = MetadataObjects.of(
            [self.name()], MetadataObject.Type.METALAKE
        )
        self._metadata_object_role_operations = MetadataObjectRoleOperations(
            self.name(), metalake_object, client
        )
        self._object_secret_operations = MetadataObjectSecretOperations(
            self.name(), metalake_object, client
        )

    def list_ontologies(self) -> list[str]:
        """Lists visible ontology names."""
        return self._ontology_operations.list_ontologies()

    def load_ontology(self, name: str) -> Ontology:
        """Loads the latest ontology snapshot."""
        return self._ontology_operations.load_ontology(name)

    def create_ontology(
        self,
        name: str,
        comment: Optional[str],
        definition: dict,
        properties: Optional[dict[str, str]] = None,
    ) -> Ontology:
        """Creates an ontology."""
        return self._ontology_operations.create_ontology(
            name, comment, definition, properties
        )

    def import_ontology(self, document: str, document_format: str = "yaml") -> Ontology:
        """Imports an Ossie ontology document."""
        return self._ontology_operations.import_ontology(document, document_format)

    def export_ontology(self, name: str, document_format: str = "yaml") -> str:
        """Exports the ontology as an Ossie document."""
        return self._ontology_operations.export_ontology(name, document_format)

    def alter_ontology(self, name: str, *changes: OntologyChange) -> Ontology:
        """Applies an ordered batch of changes."""
        return self._ontology_operations.alter_ontology(name, *changes)

    def drop_ontology(self, name: str) -> bool:
        """Drops an ontology with no live mappings."""
        return self._ontology_operations.drop_ontology(name)

    def list_ontology_mappings(self, name: str) -> list[NameIdentifier]:
        """Lists the visible mapping identifiers, relative to the metalake."""
        return self._ontology_operations.list_ontology_mappings(name)

    def list_catalogs(self) -> List[str]:
        """List all the catalogs under this metalake.

        Raises:
            NoSuchMetalakeException if the metalake with specified namespace does not exist.

        Returns:
            A list of the catalog names under this metalake.
        """
        url = f"api/metalakes/{encode_string(self.name())}/catalogs"
        response = self.rest_client.get(url, error_handler=CATALOG_ERROR_HANDLER)
        entity_list = EntityListResponse.from_json(response.body, infer_missing=True)
        entity_list.validate()
        return [identifier.name() for identifier in entity_list.identifiers()]

    def list_catalogs_info(self, include_properties: bool = True) -> List[Catalog]:
        """List all the catalogs with their information under this metalake.

        Args:
            include_properties: Whether to resolve catalog properties. Defaults to True.
                False returns lightweight descriptors without initializing server-side
                catalog wrappers. Their properties retain only in-use, read from stored
                metadata and defaulting to "true" when absent; name, type, provider,
                comment, and audit information remain populated. Use descriptors for discovery
                only. Call load_catalog before reading, comparing, or altering properties.

        Raises:
            NoSuchMetalakeException if the metalake with specified namespace does not exist.

        Returns:
            A list of Catalog under the specified namespace.
        """
        params = {
            "details": "true",
            "includeProperties": str(include_properties).lower(),
        }
        url = f"api/metalakes/{encode_string(self.name())}/catalogs"
        response = self.rest_client.get(
            url, params=params, error_handler=CATALOG_ERROR_HANDLER
        )
        catalog_list = CatalogListResponse.from_json(response.body, infer_missing=True)

        return [
            DTOConverters.to_catalog(self.name(), catalog, self.rest_client)
            for catalog in catalog_list.catalogs()
        ]

    def load_catalog(self, name: str) -> Catalog:
        """Load the catalog with specified name.

        Args:
            name: The name of the catalog to load.

        Raises:
            NoSuchCatalogException if the catalog with specified name does not exist.

        Returns:
            The Catalog with specified name.
        """
        url = self.API_METALAKES_CATALOGS_PATH.format(
            encode_string(self.name()), encode_string(name)
        )
        response = self.rest_client.get(url, error_handler=CATALOG_ERROR_HANDLER)
        catalog_resp = CatalogResponse.from_json(response.body, infer_missing=True)

        return DTOConverters.to_catalog(
            self.name(), catalog_resp.catalog(), self.rest_client
        )

    def create_catalog(
        self,
        name: str,
        catalog_type: Catalog.Type,
        provider: str,
        comment: str,
        properties: Dict[str, str],
        secret_bindings: Mapping[str, SecretBinding] = _EMPTY_SECRET_BINDINGS,
        secret_references: Mapping[str, SecretReference] = _EMPTY_SECRET_REFERENCES,
    ) -> Catalog:
        """Create a new catalog with specified name, catalog type, comment and properties.

        Args:
            name: The name of the catalog.
            catalog_type: The type of the catalog.
            provider: The provider of the catalog. This parameter can be None if the catalog
            provides a managed implementation. Currently, the model and fileset catalog support
            None provider. For the details, please refer to the Catalog.Type.
            comment: The comment of the catalog.
            properties: The properties of the catalog.
            secret_bindings: Optional property key → binding (provider + plaintext) for write-through.
            secret_references: Optional property key → locator attributes.

        Raises:
            NoSuchMetalakeException if the metalake does not exist.
            CatalogAlreadyExistsException if the catalog with specified name already exists.

        Returns:
            The created Catalog.
        """

        catalog_create_request = CatalogCreateRequest(
            name=name,
            catalog_type=catalog_type,
            provider=provider,
            comment=comment,
            properties=properties,
            secret_bindings=secret_bindings,
            secret_references=secret_references,
        )
        catalog_create_request.validate()

        url = f"api/metalakes/{encode_string(self.name())}/catalogs"
        response = self.rest_client.post(
            url, json=catalog_create_request, error_handler=CATALOG_ERROR_HANDLER
        )
        catalog_resp = CatalogResponse.from_json(response.body, infer_missing=True)
        catalog_resp.validate()

        return DTOConverters.to_catalog(
            self.name(), catalog_resp.catalog(), self.rest_client
        )

    def alter_catalog(self, name: str, *changes: CatalogChange) -> Catalog:
        """Alter the catalog with specified name by applying the changes.

        Args:
            name: the name of the catalog.
            changes: the changes to apply to the catalog.

        Raises:
            NoSuchCatalogException if the catalog with specified name does not exist.
            IllegalArgumentException if the changes are invalid.

        Returns:
            the altered Catalog.
        """

        reqs = [DTOConverters.to_catalog_update_request(change) for change in changes]
        updates_request = CatalogUpdatesRequest(reqs)
        updates_request.validate()

        url = self.API_METALAKES_CATALOGS_PATH.format(
            encode_string(self.name()), encode_string(name)
        )
        response = self.rest_client.put(
            url, json=updates_request, error_handler=CATALOG_ERROR_HANDLER
        )
        catalog_response = CatalogResponse.from_json(response.body, infer_missing=True)
        catalog_response.validate()

        return DTOConverters.to_catalog(
            self.name(), catalog_response.catalog(), self.rest_client
        )

    def drop_catalog(self, name: str, force: bool = False) -> bool:
        """Drop the catalog with specified name.

        Args:
            name: the name of the catalog.
            force: whether to force drop the catalog.

        Returns:
            true if the catalog is dropped successfully, false if the catalog does not exist.
        """
        params = {"force": str(force)}
        url = self.API_METALAKES_CATALOGS_PATH.format(
            encode_string(self.name()), encode_string(name)
        )
        response = self.rest_client.delete(
            url, params=params, error_handler=CATALOG_ERROR_HANDLER
        )

        drop_response = DropResponse.from_json(response.body, infer_missing=True)
        drop_response.validate()

        return drop_response.dropped()

    def enable_catalog(self, name: str):
        """Enable the catalog with specified name. If the catalog is already in use, this method does nothing.

        Args:
            name: the name of the catalog.

        Raises:
            NoSuchCatalogException if the catalog with specified name does not exist.
        """

        catalog_enable_request = CatalogSetRequest(in_use=True)
        catalog_enable_request.validate()

        url = self.API_METALAKES_CATALOGS_PATH.format(
            encode_string(self.name()), encode_string(name)
        )
        self.rest_client.patch(
            url, json=catalog_enable_request, error_handler=CATALOG_ERROR_HANDLER
        )

    def disable_catalog(self, name: str):
        """Disable the catalog with specified name. If the catalog is already disabled, this method does nothing.

        Args:
            name: the name of the catalog.

        Raises:
            NoSuchCatalogException if the catalog with specified name does not exist.
        """

        catalog_disable_request = CatalogSetRequest(in_use=False)
        catalog_disable_request.validate()

        url = self.API_METALAKES_CATALOGS_PATH.format(
            encode_string(self.name()), encode_string(name)
        )
        self.rest_client.patch(
            url, json=catalog_disable_request, error_handler=CATALOG_ERROR_HANDLER
        )

    def test_connection(self, name: str, *changes: CatalogChange) -> None:
        """Test an existing catalog connection with optional proposed changes.

        Args:
            name: The name of the existing catalog.
            changes: Proposed catalog changes to apply temporarily without persisting.

        Raises:
            NoSuchCatalogException: If the catalog does not exist.
            UnsupportedOperationException: If the catalog does not define a connection probe.
            ConnectionFailedException: If the catalog cannot reach its external system.
        """
        url = (
            self.API_METALAKES_CATALOGS_PATH.format(
                encode_string(self.name()), encode_string(name)
            )
            + "/testConnection"
        )
        if changes:
            requests = [
                DTOConverters.to_catalog_update_request(change) for change in changes
            ]
            updates_request = CatalogUpdatesRequest(requests)
            updates_request.validate()
            response = self.rest_client.post(
                url, json=updates_request, error_handler=CATALOG_ERROR_HANDLER
            )
        else:
            response = self.rest_client.post(url, error_handler=CATALOG_ERROR_HANDLER)
        self._check_test_connection_response(response)

    def test_connection_before_create(
        self,
        name: str,
        catalog_type: Catalog.Type,
        provider: str,
        comment: str,
        properties: Dict[str, str],
        secret_bindings: Mapping[str, SecretBinding] = _EMPTY_SECRET_BINDINGS,
        secret_references: Mapping[str, SecretReference] = _EMPTY_SECRET_REFERENCES,
    ) -> None:
        """Test whether a catalog can be created with the given parameters, without creating it.

        Secrets are resolved the same way as in `create_catalog`. The plaintext of
        `secret_bindings` is used only for this test and is never persisted.

        Args:
            name: The name of the catalog to be tested.
            catalog_type: The type of the catalog.
            provider: The provider of the catalog.
            comment: The comment of the catalog.
            properties: The properties of the catalog.
            secret_bindings: Optional property key → binding (provider + plaintext).
            secret_references: Optional property key → locator attributes.

        Raises:
            ConnectionFailedException: If the catalog cannot reach its external system.
            UnsupportedOperationException: If the catalog does not define a connection probe.
            IllegalArgumentException: If the server rejects the parameters.
            ValueError: If local validation rejects the request before any HTTP call, for
                example when the catalog name is empty.
        """
        catalog_create_request = CatalogCreateRequest(
            name=name,
            catalog_type=catalog_type,
            provider=provider,
            comment=comment,
            properties=properties,
            secret_bindings=secret_bindings,
            secret_references=secret_references,
        )
        catalog_create_request.validate()

        url = f"api/metalakes/{encode_string(self.name())}/catalogs/testConnection"
        response = self.rest_client.post(
            url, json=catalog_create_request, error_handler=CATALOG_ERROR_HANDLER
        )
        self._check_test_connection_response(response)

    @staticmethod
    def _check_test_connection_response(response) -> None:
        """Raise the matching exception when a test connection response reports a failure."""
        base_response = BaseResponse.from_json(response.body, infer_missing=True)
        base_response.validate()
        if base_response.code() == 0:
            return

        error_response = ErrorResponse.from_json(response.body, infer_missing=True)
        error_response.validate()
        CATALOG_ERROR_HANDLER.handle(error_response)

    ##########
    # Job operations
    ##########

    def list_job_templates(self) -> List[JobTemplate]:
        """List all the registered job templates in Gravitino.

        Returns:
            List of job templates.
        """
        params = {"details": "true"}
        url = self.API_METALAKES_JOB_TEMPLATES_PATH.format(encode_string(self.name()))
        response = self.rest_client.get(
            url, params=params, error_handler=JOB_ERROR_HANDLER
        )
        resp = JobTemplateListResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return [
            DTOConverters.from_job_template_dto(dto) for dto in resp.job_templates()
        ]

    def register_job_template(self, job_template: JobTemplate) -> None:
        """Register a job template with the specified job template to Gravitino. The registered
        job template will be maintained in Gravitino, allowing it to be executed later.

        Args:
            job_template: The job template to register.

        Raises:
            JobTemplateAlreadyExists: If a job template with the same name already exists.
        """
        url = self.API_METALAKES_JOB_TEMPLATES_PATH.format(encode_string(self.name()))
        req = JobTemplateRegisterRequest(
            DTOConverters.to_job_template_dto(job_template)
        )

        self.rest_client.post(url, json=req, error_handler=JOB_ERROR_HANDLER)

    def get_job_template(self, job_template_name: str) -> JobTemplate:
        """Retrieves a job template by its name.

        Args:
            job_template_name: The name of the job template to retrieve.

        Returns:
            The job template if found, otherwise raises an exception.

        Raises:
            NoSuchJobTemplateException: If no job template with the specified name exists.
        """
        if not job_template_name or not job_template_name.strip():
            raise ValueError("Job template name cannot be null or empty")

        url = (
            f"{self.API_METALAKES_JOB_TEMPLATES_PATH.format(encode_string(self.name()))}/"
            f"{encode_string(job_template_name)}"
        )
        response = self.rest_client.get(url, error_handler=JOB_ERROR_HANDLER)
        resp = JobTemplateResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return DTOConverters.from_job_template_dto(resp.job_template())

    def delete_job_template(self, job_template_name: str) -> bool:
        """
        Deletes a job template by its name. This will remove the job template from Gravitino, and it
        will no longer be available for execution. Only when all the jobs associated with this job
        template are completed, failed or cancelled, the job template can be deleted successfully,
        otherwise it will throw InUseException. Returns false if the job template to be deleted does
        not exist.

        The deletion of a job template will also delete all the jobs associated with this template.

        Args:
            job_template_name: The name of the job template to delete.

        Returns:
            bool: True if the job template was deleted successfully, False if the job template
            does not exist.

        Raises:
            InUseException: If the job template is currently in use by any jobs, it cannot be deleted.
        """
        if not job_template_name or not job_template_name.strip():
            raise ValueError("Job template name cannot be null or empty")

        url = (
            f"{self.API_METALAKES_JOB_TEMPLATES_PATH.format(encode_string(self.name()))}/"
            f"{encode_string(job_template_name)}"
        )
        response = self.rest_client.delete(url, error_handler=JOB_ERROR_HANDLER)

        drop_response = DropResponse.from_json(response.body, infer_missing=True)
        drop_response.validate()

        return drop_response.dropped()

    def alter_job_template(
        self, job_template_name: str, *changes: JobTemplateChange
    ) -> JobTemplate:
        """Alter the job template with specified name by applying the changes.

        Args:
            job_template_name: the name of the job template.
            changes: the changes to apply to the job template.

        Raises:
            NoSuchJobTemplateException if the job template with specified name does not exist.
            IllegalArgumentException if the changes are invalid.

        Returns:
            the altered JobTemplate.
        """

        reqs = [
            DTOConverters.to_job_template_update_request(change) for change in changes
        ]
        updates_request = JobTemplateUpdatesRequest(reqs)

        url = (
            f"{self.API_METALAKES_JOB_TEMPLATES_PATH.format(encode_string(self.name()))}/"
            f"{encode_string(job_template_name)}"
        )
        response = self.rest_client.put(
            url, json=updates_request, error_handler=JOB_ERROR_HANDLER
        )
        job_template_response = JobTemplateResponse.from_json(
            response.body, infer_missing=True
        )
        job_template_response.validate()

        return DTOConverters.from_job_template_dto(job_template_response.job_template())

    def list_jobs(self, job_template_name: str = None) -> List[JobHandle]:
        """List all the jobs under this metalake.

        Args:
            job_template_name: The name of the job template to filter jobs by. If None, all jobs are listed.

        Returns:
            A list of JobHandle objects representing the jobs.
        """
        params = {"jobTemplateName": job_template_name} if job_template_name else {}
        url = self.API_METALAKES_JOB_RUNS_PATH.format(encode_string(self.name()))
        response = self.rest_client.get(
            url, params=params, error_handler=JOB_ERROR_HANDLER
        )
        resp = JobListResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return [GenericJobHandle(dto) for dto in resp.jobs()]

    def get_job(self, job_id: str, include_output: bool = False) -> JobHandle:
        """Retrieves a job by its ID, optionally including its captured stdout/stderr output.

        Output is fetched live from the job executor on every call, not persisted, so
        ``include_output`` should only be set to ``True`` when the output is actually needed.

        Args:
            job_id: The ID of the job to retrieve.
            include_output: Whether to also fetch and populate the job's stdout/stderr output.

        Returns:
            The JobHandle representing the job if found, otherwise raises an exception.

        Raises:
            NoSuchJobException: If no job with the specified ID exists.
        """
        if not job_id or not job_id.strip():
            raise ValueError("Job ID cannot be null or empty")

        url = (
            f"{self.API_METALAKES_JOB_RUNS_PATH.format(encode_string(self.name()))}"
            f"/{encode_string(job_id)}"
        )
        params = {"includeOutput": "true"} if include_output else {}
        response = self.rest_client.get(
            url, params=params, error_handler=JOB_ERROR_HANDLER
        )
        resp = JobResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return GenericJobHandle(resp.job())

    def run_job(self, job_template_name: str, job_conf: Dict[str, str]) -> JobHandle:
        """Runs a job based on the specified job template and configuration.

        Args:
            job_template_name: The name of the job template to use for running the job.
            job_conf: A dictionary containing the configuration for the job.

        Returns:
            A JobHandle representing the started job.

        Raises:
            NoSuchJobTemplateException: If no job template with the specified name exists.
        """
        url = f"{self.API_METALAKES_JOB_RUNS_PATH.format(encode_string(self.name()))}"
        request = JobRunRequest(job_template_name, job_conf)

        response = self.rest_client.post(
            url, json=request, error_handler=JOB_ERROR_HANDLER
        )
        resp = JobResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return GenericJobHandle(resp.job())

    def cancel_job(self, job_id: str) -> JobHandle:
        """Cancels a job by its ID.

        Args:
            job_id: The ID of the job to cancel.

        Returns:
            A JobHandle representing the cancelled job.

        Raises:
            NoSuchJobException: If no job with the specified ID exists.
        """
        if not job_id or not job_id.strip():
            raise ValueError("Job ID cannot be null or empty")

        url = (
            f"{self.API_METALAKES_JOB_RUNS_PATH.format(encode_string(self.name()))}"
            f"/{encode_string(job_id)}"
        )
        response = self.rest_client.post(url, error_handler=JOB_ERROR_HANDLER)
        resp = JobResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return GenericJobHandle(resp.job())

    def article_operations(self) -> KnowledgeBaseArticleOperations:
        """Return article operations using this metalake's authenticated client."""
        return ArticleOperations(self.name(), self.rest_client)

    def list_domains(self) -> list[str]:
        """List visible domain names, including subdomains."""
        response = self.rest_client.get(
            f"api/metalakes/{encode_string(self.name())}/domains",
            error_handler=DOMAIN_ERROR_HANDLER,
        )
        result = DomainNamesListResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return result.names()

    def list_domains_info(self) -> list[Domain]:
        """List visible domain snapshots, including subdomains."""
        response = self.rest_client.get(
            f"api/metalakes/{encode_string(self.name())}/domains",
            params={"details": "true"},
            error_handler=DOMAIN_ERROR_HANDLER,
        )
        result = DomainListResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return [
            GenericDomain(self.name(), dto, self.rest_client)
            for dto in result.domains()
        ]

    def get_domain(self, name: str) -> Domain:
        """Load a domain by name; hidden drafts raise NoSuchDomainException."""
        response = self.rest_client.get(
            domain_path(self.name(), name),
            error_handler=DOMAIN_ERROR_HANDLER,
        )
        result = DomainResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return GenericDomain(self.name(), result.domain(), self.rest_client)

    def create_domain(
        self,
        name: str,
        comment: Optional[str],
        properties: Optional[dict[str, str]],
        backing_tag: str,
        create_backing_tag: bool,
    ) -> Domain:
        """Create a draft top-level domain with an explicit new or existing tag."""
        Precondition.check_argument(
            backing_tag is not None, "backing_tag must not be None"
        )
        request = DomainCreateRequest(
            name,
            comment,
            properties,
            None,
            BackingTagCreate(backing_tag, create_backing_tag),
        )
        request.validate()
        response = self.rest_client.post(
            f"api/metalakes/{encode_string(self.name())}/domains",
            json=request,
            error_handler=DOMAIN_ERROR_HANDLER,
        )
        result = DomainResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return GenericDomain(self.name(), result.domain(), self.rest_client)

    def alter_domain(self, name: str, *changes: DomainChangeVariant) -> Domain:
        """Alter name, comment or properties; the backing tag is unchanged."""
        request = DomainUpdatesRequest.from_changes(changes)
        request.validate()
        response = self.rest_client.put(
            domain_path(self.name(), name),
            json=request,
            error_handler=DOMAIN_ERROR_HANDLER,
        )
        result = DomainResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return GenericDomain(self.name(), result.domain(), self.rest_client)

    def delete_domain(self, name: str) -> bool:
        """Delete a draft domain, preserving its backing tag and object tags.

        Return False if the domain is missing or hidden from the caller.
        A published domain raises IllegalArgumentException, even if it has members.
        A draft with subdomains, glossary terms, or Knowledge Base Articles raises
        NonEmptyDomainException.
        """
        response = self.rest_client.delete(
            domain_path(self.name(), name),
            error_handler=DOMAIN_ERROR_HANDLER,
        )
        result = DropResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return result.dropped()

    #########
    # Glossary term operations
    #########
    def _terms_path(self) -> str:
        return f"api/metalakes/{encode_string(self.name())}/terms"

    def _term_snapshot(self, response) -> GlossaryTerm:
        result = TermResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return GenericGlossaryTerm(self.name(), result.term(), self.rest_client)

    def _term_snapshots(self, response, response_type=TermListResponse):
        result = response_type.from_json(response.body, infer_missing=True)
        result.validate()
        return [
            GenericGlossaryTerm(self.name(), dto, self.rest_client)
            for dto in result.terms()
        ]

    @staticmethod
    def _check_term_status(status) -> None:
        Precondition.check_argument(
            status is None or isinstance(status, GlossaryTerm.Status),
            "status must be a GlossaryTerm.Status or None",
        )

    def list_terms(self) -> list[str]:
        """List the names of visible glossary terms."""
        response = self.rest_client.get(
            self._terms_path(), error_handler=GLOSSARY_ERROR_HANDLER
        )
        result = TermNamesListResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return result.names()

    def list_terms_info(self) -> list[GlossaryTerm]:
        """List visible glossary term snapshots."""
        response = self.rest_client.get(
            self._terms_path(),
            params={"details": "true"},
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshots(response)

    def get_term(
        self, name: str, status: Optional[GlossaryTerm.Status] = None
    ) -> GlossaryTerm:
        """Load a term by name; absent or hidden terms raise NoSuchTermException."""
        self._check_term_status(status)
        params = {"status": status.name} if status is not None else None
        response = self.rest_client.get(
            glossary_term_path(self.name(), name),
            params=params,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshot(response)

    def create_term(self, spec: TermSpec) -> GlossaryTerm:
        """Create a term and its initial relationships atomically."""
        Precondition.check_argument(
            isinstance(spec, TermSpec), "spec must be a TermSpec"
        )
        request = TermCreateRequest.from_spec(spec)
        request.validate()
        response = self.rest_client.post(
            self._terms_path(),
            json=request,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshot(response)

    def alter_term(
        self,
        name: str,
        *changes: TermChangeVariant,
        expected_revision: Optional[str] = None,
    ) -> GlossaryTerm:
        """Apply term changes atomically and return the new snapshot."""
        request = TermUpdatesRequest.from_changes(changes, expected_revision)
        request.validate()
        response = self.rest_client.put(
            glossary_term_path(self.name(), name),
            json=request,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshot(response)

    def drop_term(self, name: str) -> bool:
        """Drop a term. Return False when it is missing or hidden."""
        response = self.rest_client.delete(
            glossary_term_path(self.name(), name),
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        result = DropResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return result.dropped()

    def match_terms(
        self,
        words,
        domain: Optional[str] = None,
        include_bindings: bool = False,
    ) -> list[GlossaryTerm]:
        """Look up at most 20 business words by term name or synonym."""
        Precondition.check_argument(
            isinstance(words, Sequence)
            and not isinstance(words, (str, bytes))
            and 1 <= len(words) <= 20
            and all(isinstance(word, str) and bool(word.strip()) for word in words),
            "words must contain 1 to 20 non-blank words",
        )
        Precondition.check_argument(
            domain is None or (isinstance(domain, str) and bool(domain.strip())),
            "domain must not be blank",
        )
        Precondition.check_argument(
            isinstance(include_bindings, bool),
            "include_bindings must be a boolean",
        )
        params = {
            "details": "true",
            "match": list(words),
            "bindings": str(include_bindings).lower(),
        }
        if domain is not None:
            params["domain"] = domain
        response = self.rest_client.get(
            self._terms_path(),
            params=params,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshots(response)

    def list_term_relations(
        self,
        name: str,
        direction: GlossaryOperations.RelationDirection,
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[GlossaryTerm]:
        """List visible direct neighbours of a term in the requested direction."""
        Precondition.check_argument(
            isinstance(direction, GlossaryOperations.RelationDirection),
            "direction must be a GlossaryOperations.RelationDirection",
        )
        self._check_term_status(status)
        params = {"direction": direction.name}
        if status is not None:
            params["status"] = status.name
        response = self.rest_client.get(
            glossary_term_path(self.name(), name) + "/relations",
            params=params,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshots(response)

    def get_term_hierarchy(
        self,
        name: str,
        direction: GlossaryOperations.HierarchyDirection = (
            GlossaryOperations.HierarchyDirection.NARROWER
        ),
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[GlossaryTerm]:
        """Walk the hierarchy from a term, excluding the root itself."""
        Precondition.check_argument(
            isinstance(direction, GlossaryOperations.HierarchyDirection),
            "direction must be a GlossaryOperations.HierarchyDirection",
        )
        self._check_term_status(status)
        params = {"direction": direction.name}
        if status is not None:
            params["status"] = status.name
        response = self.rest_client.get(
            glossary_term_path(self.name(), name) + "/hierarchy",
            params=params,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshots(response, TermTreeResponse)

    def list_term_revisions(
        self,
        name: str,
        before_revision_id: Optional[int] = None,
        limit: int = 100,
    ) -> list[int]:
        """List visible revision IDs in descending order, newest first."""
        Precondition.check_argument(
            before_revision_id is None
            or (
                isinstance(before_revision_id, int)
                and not isinstance(before_revision_id, bool)
                and before_revision_id > 0
            ),
            "before_revision_id must be a positive integer",
        )
        Precondition.check_argument(
            isinstance(limit, int)
            and not isinstance(limit, bool)
            and 1 <= limit <= 100,
            "limit must be between 1 and 100",
        )
        params = {"limit": str(limit)}
        if before_revision_id is not None:
            params["beforeRevisionId"] = str(before_revision_id)
        response = self.rest_client.get(
            glossary_term_path(self.name(), name) + "/revisions",
            params=params,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        result = TermRevisionListResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return result.revisions()

    def get_term_revision(self, name: str, revision_id: int) -> GlossaryTerm:
        """Read an exact historical revision of a term."""
        Precondition.check_argument(
            isinstance(revision_id, int)
            and not isinstance(revision_id, bool)
            and revision_id > 0,
            "revision_id must be a positive integer",
        )
        response = self.rest_client.get(
            glossary_term_path(self.name(), name) + f"/revisions/{revision_id}",
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        return self._term_snapshot(response)

    def list_term_bindings(
        self,
        name: str,
        kind: Optional[TermBinding.Kind] = None,
        types: Optional[Sequence[MetadataObject.Type]] = None,
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[TermBinding]:
        """List visible objects and metrics bound to a term."""
        Precondition.check_argument(
            kind is None or isinstance(kind, TermBinding.Kind),
            "kind must be a TermBinding.Kind or None",
        )
        Precondition.check_argument(
            types is None
            or (
                isinstance(types, Sequence)
                and not isinstance(types, (str, bytes))
                and all(isinstance(type_, MetadataObject.Type) for type_ in types)
            ),
            "types must contain MetadataObject.Type values",
        )
        self._check_term_status(status)
        params = {}
        if kind is not None:
            params["kind"] = kind.name
        if types:
            params["types"] = [type_.name for type_ in types]
        if status is not None:
            params["status"] = status.name
        response = self.rest_client.get(
            glossary_term_path(self.name(), name) + "/objects",
            params=params or None,
            error_handler=GLOSSARY_ERROR_HANDLER,
        )
        result = TermBindingListResponse.from_json(response.body, infer_missing=True)
        result.validate()
        return [binding.binding() for binding in result.bindings()]

    #########
    # Tag operations
    #########
    def list_tags(self) -> list[str]:
        """List all the tag names under a metalake.

        Returns:
            list[str]: The list of tag names.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_TAGS_PATH.format(encode_string(self.name()))

        response = self.rest_client.get(url, error_handler=TAG_ERROR_HANDLER)
        resp = TagNamesListResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return resp.tag_names()

    def list_tags_info(self) -> List[Tag]:
        """
        List tags information under a metalake.

        Returns:
            list[Tag]: The list of tag information.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_TAGS_PATH.format(encode_string(self.name()))

        response = self.rest_client.get(
            url,
            params={"details": "true"},
            error_handler=TAG_ERROR_HANDLER,
        )
        list_info_resp = TagListResponse.from_json(response.body, infer_missing=True)
        list_info_resp.validate()

        return [
            GenericTag(
                self.name(),
                tag_dto,
                self.rest_client,
            )
            for tag_dto in list_info_resp.tags()
        ]

    def get_tag(self, tag_name) -> Tag:
        """
        Get a tag by its name under a metalake.

        Args:
            tag_name (str): The name of the tag.

        Returns:
            Tag: The tag information.

        Raises:
            NoSuchTagException: If the tag does not exist.
        """
        Precondition.check_string_not_empty(
            tag_name, "tag name must not be null or empty"
        )
        url = self.API_METALAKES_TAG_PATH.format(
            encode_string(self.name()), encode_string(tag_name)
        )
        response = self.rest_client.get(url, error_handler=TAG_ERROR_HANDLER)

        tag_resp = TagResponse.from_json(response.body, infer_missing=True)
        tag_resp.validate()

        return GenericTag(self.name(), tag_resp.tag(), self.rest_client)

    def create_tag(self, tag_name, comment, properties, allowed_values=None) -> Tag:
        """
        Create a new tag under a metalake.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
            TagAlreadyExistsException: If the tag already exists.

        Args:
            tag_name (str): The name of the tag.
            comment (str): The comment of the tag.
            properties (dict[str, str]): The properties of the tag.
            allowed_values (list[str] | None): The allowed assignment values.

        Returns:
            Tag: The tag information.
        """
        tag_create_request = TagCreateRequest(
            tag_name,
            comment,
            properties,
            allowed_values,
        )
        tag_create_request.validate()

        url = self.API_METALAKES_TAGS_PATH.format(encode_string(self.name()))

        response = self.rest_client.post(
            url,
            json=tag_create_request,
            error_handler=TAG_ERROR_HANDLER,
        )
        tag_resp = TagResponse.from_json(response.body, infer_missing=True)
        tag_resp.validate()

        return GenericTag(self.name(), tag_resp.tag(), self.rest_client)

    def alter_tag(self, tag_name, *changes) -> Tag:
        """
        Alter a tag under a metalake.

        Args:
            tag_name (str): The name of the tag.
            changes (TagChange): The changes to apply to the tag.

        Returns:
            Tag: The altered tag.

        Raises:
            NoSuchTagException: If the tag does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
            IllegalArgumentException: If the changes cannot be applied to the tag.
            TagAlreadyExistsException: If a tag with the new name already exists.
        """
        Precondition.check_argument(
            StringUtils.is_not_blank(tag_name),
            "tag name must not be null or empty",
        )
        Precondition.check_argument(
            changes is not None and len(changes) > 0,
            "at least one change is required",
        )
        updates = [DTOConverters.to_tag_update_request(change) for change in changes]
        update_req = TagUpdatesRequest(updates)
        update_req.validate()

        url = self.API_METALAKES_TAG_PATH.format(
            encode_string(self.name()), encode_string(tag_name)
        )
        response = self.rest_client.put(
            url,
            json=update_req,
            error_handler=TAG_ERROR_HANDLER,
        )
        tag_resp: TagResponse = TagResponse.from_json(response.body, infer_missing=True)

        tag_resp.validate()
        return GenericTag(
            self.name(),
            tag_resp.tag(),
            self.rest_client,
        )

    def delete_tag(self, tag_name) -> bool:
        """
        Delete a tag under a metalake.

        Args:
            tag_name (str): The name of the tag.

        Returns:
            bool: True if the tag was deleted, False otherwise.

        Raises:
            NoSuchTagException: If the tag does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_argument(
            StringUtils.is_not_blank(tag_name),
            "tag name must not be null or empty",
        )

        url = self.API_METALAKES_TAG_PATH.format(
            encode_string(self.name()), encode_string(tag_name)
        )
        response = self.rest_client.delete(
            url,
            error_handler=TAG_ERROR_HANDLER,
        )
        drop_response = DropResponse.from_json(response.body, infer_missing=True)
        drop_response.validate()

        return drop_response.dropped()

    def list_policy_associations_for_tag(self, tag_name) -> list[PolicyTagAssociation]:
        """
        List the policy associations of a tag under a metalake.

        Args:
            tag_name (str): The name of the tag.

        Returns:
            list[PolicyTagAssociation]: The policy associations of the tag.

        Raises:
            NoSuchTagException: If the tag does not exist.
        """
        url = self.API_METALAKES_TAG_POLICIES_PATH.format(
            encode_string(self.name()), encode_string(tag_name)
        )
        response = self.rest_client.get(
            url,
            params={"details": "true"},
            error_handler=TAG_ERROR_HANDLER,
        )
        resp = PolicyForTagAssociationListResponse.from_json(
            response.body, infer_missing=True
        )
        resp.validate()

        tag = self.get_tag(tag_name)
        return [
            GenericPolicyTagAssociation(
                GenericPolicy(association.policy()),
                tag,
                association.selector().to_selector(),
            )
            for association in resp.associations()
        ]

    def add_policy_for_tag(
        self,
        tag_name,
        policy_name,
        selector: PolicyAssociationSelector = None,
    ) -> PolicyTagAssociation:
        """
        Associate a policy with a tag under a metalake. When no selector is
        given, the association applies to all values of the tag.

        Args:
            tag_name (str): The name of the tag.
            policy_name (str): The name of the policy.
            selector (PolicyAssociationSelector): The selector scoping the
                association, or None for all tag values.

        Returns:
            PolicyTagAssociation: The created policy association.

        Raises:
            NoSuchTagException: If the tag does not exist.
            NoSuchPolicyException: If the policy does not exist.
            PolicyAlreadyAssociatedException: If the policy is already
                associated with the tag.
        """
        if selector is None:
            selector = AllValuesSelector.get()
        add_request = PolicyTagAddRequest(
            PolicyAssociationSelectorDTO.from_selector(selector)
        )
        add_request.validate()

        url = self.API_METALAKES_TAG_POLICY_PATH.format(
            encode_string(self.name()),
            encode_string(tag_name),
            encode_string(policy_name),
        )
        response = self.rest_client.post(
            url,
            json=add_request,
            error_handler=TAG_ERROR_HANDLER,
        )
        resp = PolicyTagAssociationResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return GenericPolicyTagAssociation(
            self.get_policy(resp.policy()),
            self.get_tag(resp.tag()),
            resp.selector().to_selector(),
        )

    def remove_policy_from_tag(self, tag_name, policy_name) -> None:
        """
        Remove the association between a policy and a tag under a metalake.

        Args:
            tag_name (str): The name of the tag.
            policy_name (str): The name of the policy.

        Raises:
            NoSuchTagException: If the tag does not exist.
            NoSuchPolicyException: If the policy does not exist.
        """
        url = self.API_METALAKES_TAG_POLICY_PATH.format(
            encode_string(self.name()),
            encode_string(tag_name),
            encode_string(policy_name),
        )
        # The server returns HTTP 204 with no body on success, so the
        # response body must not be parsed here.
        self.rest_client.delete(
            url,
            error_handler=TAG_ERROR_HANDLER,
        )

    #########
    # Policy operations
    #########
    def list_policies(self) -> list[str]:
        """List all the policy names under a metalake.

        Returns:
            list[str]: The list of policy names.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_POLICIES_PATH.format(encode_string(self.name()))

        response = self.rest_client.get(url, error_handler=POLICY_ERROR_HANDLER)
        resp = PolicyNameListResponse.from_json(response.body, infer_missing=True)
        resp.validate()

        return resp.names

    def list_policy_infos(self) -> List[Policy]:
        """
        List policies information under a metalake.

        Returns:
            list[Policy]: The list of policy information.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_POLICIES_PATH.format(encode_string(self.name()))

        response = self.rest_client.get(
            url,
            params={"details": "true"},
            error_handler=POLICY_ERROR_HANDLER,
        )
        list_info_resp = PolicyListResponse.from_json(response.body, infer_missing=True)
        list_info_resp.validate()

        return [GenericPolicy(policy_dto) for policy_dto in list_info_resp.policies()]

    def get_policy(self, policy_name) -> Policy:
        """
        Get a policy by its name under a metalake.

        Args:
            policy_name (str): The name of the policy.

        Returns:
            Policy: The policy information.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        Precondition.check_string_not_empty(
            policy_name, "policy name must not be null or empty"
        )
        url = self.API_METALAKES_POLICY_PATH.format(
            encode_string(self.name()), encode_string(policy_name)
        )
        response = self.rest_client.get(url, error_handler=POLICY_ERROR_HANDLER)

        policy_resp = PolicyResponse.from_json(response.body, infer_missing=True)
        policy_resp.validate()

        return GenericPolicy(policy_resp.policy())

    def create_policy(
        self,
        policy_name,
        policy_type,
        comment,
        enabled,
        content: PolicyContent,
    ) -> Policy:
        """
        Create a new policy under a metalake.

        Args:
            policy_name (str): The name of the policy.
            policy_type (str): The type of the policy.
            comment (str): The comment of the policy.
            enabled (bool): Whether the policy is enabled.
            content (PolicyContent): The content of the policy.

        Returns:
            Policy: The policy information.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
            PolicyAlreadyExistsException: If the policy already exists.
        """
        policy_create_request = PolicyCreateRequest(
            _name=policy_name,
            _policy_type=policy_type,
            _comment=comment,
            _enabled=enabled,
            _content=DTOConverters.to_policy_content_dto(content),
        )
        policy_create_request.validate()

        url = self.API_METALAKES_POLICIES_PATH.format(encode_string(self.name()))

        response = self.rest_client.post(
            url,
            json=policy_create_request,
            error_handler=POLICY_ERROR_HANDLER,
        )
        policy_resp = PolicyResponse.from_json(response.body, infer_missing=True)
        policy_resp.validate()

        return GenericPolicy(policy_resp.policy())

    def enable_policy(self, policy_name) -> None:
        """
        Enable a policy under a metalake.

        Args:
            policy_name (str): The name of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        self._set_policy_enabled(policy_name, True)

    def disable_policy(self, policy_name) -> None:
        """
        Disable a policy under a metalake.

        Args:
            policy_name (str): The name of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        self._set_policy_enabled(policy_name, False)

    def _set_policy_enabled(self, policy_name, enabled: bool) -> None:
        url = self.API_METALAKES_POLICY_PATH.format(
            encode_string(self.name()), encode_string(policy_name)
        )
        self.rest_client.patch(
            url,
            json=PolicySetRequest(enabled),
            error_handler=POLICY_ERROR_HANDLER,
        )

    def alter_policy(self, policy_name, *changes: PolicyChange) -> Policy:
        """
        Alter a policy under a metalake.

        Args:
            policy_name (str): The name of the policy.
            changes (PolicyChange): The changes to apply to the policy.

        Returns:
            Policy: The altered policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
            IllegalArgumentException: If the changes cannot be applied to
                the policy.
            PolicyAlreadyExistsException: If a policy with the new name
                already exists.
        """
        Precondition.check_argument(
            StringUtils.is_not_blank(policy_name),
            "policy name must not be null or empty",
        )
        Precondition.check_argument(
            changes is not None and len(changes) > 0,
            "at least one change is required",
        )
        updates = [DTOConverters.to_policy_update_request(change) for change in changes]
        update_req = PolicyUpdatesRequest(updates)
        update_req.validate()

        url = self.API_METALAKES_POLICY_PATH.format(
            encode_string(self.name()), encode_string(policy_name)
        )
        response = self.rest_client.put(
            url,
            json=update_req,
            error_handler=POLICY_ERROR_HANDLER,
        )
        policy_resp = PolicyResponse.from_json(response.body, infer_missing=True)

        policy_resp.validate()
        return GenericPolicy(policy_resp.policy())

    def delete_policy(self, policy_name) -> bool:
        """
        Delete a policy under a metalake.

        Args:
            policy_name (str): The name of the policy.

        Returns:
            bool: True if the policy was deleted, False otherwise.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_argument(
            StringUtils.is_not_blank(policy_name),
            "policy name must not be null or empty",
        )

        url = self.API_METALAKES_POLICY_PATH.format(
            encode_string(self.name()), encode_string(policy_name)
        )
        response = self.rest_client.delete(
            url,
            error_handler=POLICY_ERROR_HANDLER,
        )
        drop_response = DropResponse.from_json(response.body, infer_missing=True)
        drop_response.validate()

        return drop_response.dropped()

    def list_tag_associations_for_policy(
        self, policy_name
    ) -> list[PolicyTagAssociation]:
        """
        List the tag associations of a policy under a metalake.

        Args:
            policy_name (str): The name of the policy.

        Returns:
            list[PolicyTagAssociation]: The tag associations of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        url = self.API_METALAKES_POLICY_TAGS_PATH.format(
            encode_string(self.name()), encode_string(policy_name)
        )
        response = self.rest_client.get(
            url,
            params={"details": "true"},
            error_handler=POLICY_ERROR_HANDLER,
        )
        resp = TagForPolicyAssociationListResponse.from_json(
            response.body, infer_missing=True
        )
        resp.validate()

        policy = self.get_policy(policy_name)
        return [
            GenericPolicyTagAssociation(
                policy,
                GenericTag(self.name(), association.tag(), self.rest_client),
                association.selector().to_selector(),
            )
            for association in resp.associations()
        ]

    #########
    # Owner operations
    #########
    def get_owner(self, metadata_object: MetadataObject) -> Optional[Owner]:
        """Get the owner of a metadata object.

        Args:
            metadata_object: The metadata object to get the owner for.

        Returns:
            Optional[Owner]: The owner of the metadata object, or None if no owner is set.

        Raises:
            ForbiddenException: If the caller cannot view the owner. The default
                authorizer also returns this error for a missing glossary term.
            NoSuchMetadataObjectException: If the server reports the metadata object as missing.
            NotFoundException: If a related resource is not found.
            MetalakeNotInUseException: If the metalake is not in use.
        """
        url = self.API_METALAKES_OWNERS_PATH.format(
            encode_string(self.name()),
            f"{metadata_object.type().value}/{encode_metadata_object_name(metadata_object)}",
        )
        response = self.rest_client.get(url, error_handler=OWNER_ERROR_HANDLER)
        resp = OwnerResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.owner()

    def set_owner(
        self, metadata_object: MetadataObject, owner_name: str, owner_type: Owner.Type
    ) -> None:
        """Set the owner of a metadata object.

        Args:
            metadata_object: The metadata object to set the owner for.
            owner_name: The name of the owner.
            owner_type: The type of the owner (USER or GROUP).

        Raises:
            ForbiddenException: If the caller lacks permission to transfer ownership.
            NoSuchMetadataObjectException: If the metadata object does not exist.
            NotFoundException: If a related resource is not found.
            MetalakeNotInUseException: If the metalake is not in use.
            UnsupportedOperationException: If the operation is not supported.
        """
        url = self.API_METALAKES_OWNERS_PATH.format(
            encode_string(self.name()),
            f"{metadata_object.type().value}/{encode_metadata_object_name(metadata_object)}",
        )
        req = OwnerSetRequest(owner_name, owner_type)
        req.validate()
        response = self.rest_client.put(
            url, json=req, error_handler=OWNER_ERROR_HANDLER
        )
        set_resp = SetResponse.from_json(response.body, infer_missing=True)
        set_resp.validate()

    ####################
    # User operations
    ####################

    def add_user(self, user: str) -> User:
        """Add a user to this metalake.

        Args:
            user: The name of the user.

        Returns:
            The added User object.

        Raises:
            UserAlreadyExistsException: If a user with the same name already exists.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(user, "user name must not be null or empty")
        req = UserAddRequest(user)
        req.validate()
        url = self.API_METALAKES_USERS_PATH.format(encode_string(self.name()))
        response = self.rest_client.post(
            url, json=req, error_handler=USER_ERROR_HANDLER
        )
        resp = UserResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.user()

    def remove_user(self, user: str) -> bool:
        """Remove a user from this metalake.

        Args:
            user: The name of the user.

        Returns:
            True if the user was removed, False if the user did not exist.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(user, "user name must not be null or empty")
        url = self.API_METALAKES_USER_PATH.format(
            encode_string(self.name()), encode_string(user)
        )
        response = self.rest_client.delete(url, error_handler=USER_ERROR_HANDLER)
        remove_response = RemoveResponse.from_json(response.body, infer_missing=True)
        remove_response.validate()
        return remove_response.removed()

    def get_user(self, user: str) -> User:
        """Get a user by name from this metalake.

        Args:
            user: The name of the user.

        Returns:
            The User object.

        Raises:
            NoSuchUserException: If the user does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(user, "user name must not be null or empty")
        url = self.API_METALAKES_USER_PATH.format(
            encode_string(self.name()), encode_string(user)
        )
        response = self.rest_client.get(url, error_handler=USER_ERROR_HANDLER)
        resp = UserResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.user()

    def list_users(self) -> list[User]:
        """List all users with details under this metalake.

        Returns:
            A list of User objects.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_USERS_PATH.format(encode_string(self.name()))
        response = self.rest_client.get(
            url, params={"details": "true"}, error_handler=USER_ERROR_HANDLER
        )
        resp = UserListResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.users()

    def list_user_names(self) -> list[str]:
        """List all user names under this metalake.

        Returns:
            A list of user name strings.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_USERS_PATH.format(encode_string(self.name()))
        response = self.rest_client.get(url, error_handler=USER_ERROR_HANDLER)
        resp = UserNamesListResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.names()

    #####################
    # Group operations
    #####################

    def add_group(self, group: str) -> Group:
        """Add a group to this metalake.

        Args:
            group: The name of the group.

        Returns:
            The added Group object.

        Raises:
            GroupAlreadyExistsException: If a group with the same name already exists.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            group, "group name must not be null or empty"
        )
        req = GroupAddRequest(group)
        req.validate()
        url = self.API_METALAKES_GROUPS_PATH.format(encode_string(self.name()))
        response = self.rest_client.post(
            url, json=req, error_handler=GROUP_ERROR_HANDLER
        )
        resp = GroupResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.group()

    def remove_group(self, group: str) -> bool:
        """Remove a group from this metalake.

        Args:
            group: The name of the group.

        Returns:
            True if the group was removed, False if the group did not exist.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            group, "group name must not be null or empty"
        )
        url = self.API_METALAKES_GROUP_PATH.format(
            encode_string(self.name()), encode_string(group)
        )
        response = self.rest_client.delete(url, error_handler=GROUP_ERROR_HANDLER)
        remove_response = RemoveResponse.from_json(response.body, infer_missing=True)
        remove_response.validate()
        return remove_response.removed()

    def get_group(self, group: str) -> Group:
        """Get a group by name from this metalake.

        Args:
            group: The name of the group.

        Returns:
            The Group object.

        Raises:
            NoSuchGroupException: If the group does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            group, "group name must not be null or empty"
        )
        url = self.API_METALAKES_GROUP_PATH.format(
            encode_string(self.name()), encode_string(group)
        )
        response = self.rest_client.get(url, error_handler=GROUP_ERROR_HANDLER)
        resp = GroupResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.group()

    def list_groups(self) -> list[Group]:
        """List all groups with details under this metalake.

        Returns:
            A list of Group objects.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_GROUPS_PATH.format(encode_string(self.name()))
        response = self.rest_client.get(
            url, params={"details": "true"}, error_handler=GROUP_ERROR_HANDLER
        )
        resp = GroupListResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.groups()

    def list_group_names(self) -> list[str]:
        """List all group names under this metalake.

        Returns:
            A list of group name strings.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_GROUPS_PATH.format(encode_string(self.name()))
        response = self.rest_client.get(url, error_handler=GROUP_ERROR_HANDLER)
        resp = GroupNamesListResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.names()

    #####################
    # Role operations
    #####################

    def supports_roles(self) -> SupportsRoles:
        return self

    def support_secrets(self) -> SupportsSecrets:
        return self

    def get_secrets(self) -> Dict[str, str]:
        return self._object_secret_operations.get_secrets()

    def create_role(
        self,
        role_name: str,
        properties: Optional[Dict[str, str]] = None,
        securable_objects: Optional[List[SecurableObject]] = None,
    ) -> Role:
        """Create a new role under this metalake.

        Args:
            role_name: The name of the role.
            properties: The properties of the role.
            securable_objects: The securable objects of the role.

        Returns:
            The created Role object.

        Raises:
            RoleAlreadyExistsException: If a role with the same name already exists.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            role_name, "role name must not be null or empty"
        )
        securable_object_dtos = [
            DTOConverters.to_securable_object_dto(obj)
            for obj in (securable_objects or [])
        ]
        req = RoleCreateRequest(role_name, properties, securable_object_dtos)
        req.validate()
        url = self.API_METALAKES_ROLES_PATH.format(encode_string(self.name()))
        response = self.rest_client.post(
            url, json=req, error_handler=ROLE_ERROR_HANDLER
        )
        resp = RoleResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.role()

    def get_role(self, role_name: str) -> Role:
        """Get a role by name from this metalake.

        Args:
            role_name: The name of the role.

        Returns:
            The Role object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            role_name, "role name must not be null or empty"
        )
        url = self.API_METALAKES_ROLE_PATH.format(
            encode_string(self.name()), encode_string(role_name)
        )
        response = self.rest_client.get(url, error_handler=ROLE_ERROR_HANDLER)
        resp = RoleResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.role()

    def delete_role(self, role_name: str) -> bool:
        """Delete a role from this metalake.

        Args:
            role_name: The name of the role.

        Returns:
            True if the role was deleted, False otherwise.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            role_name, "role name must not be null or empty"
        )
        url = self.API_METALAKES_ROLE_PATH.format(
            encode_string(self.name()), encode_string(role_name)
        )
        response = self.rest_client.delete(url, error_handler=ROLE_ERROR_HANDLER)
        drop_response = DropResponse.from_json(response.body, infer_missing=True)
        drop_response.validate()
        return drop_response.dropped()

    def list_role_names(self) -> list[str]:
        """List all role names under this metalake.

        Returns:
            A list of role name strings.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        url = self.API_METALAKES_ROLES_PATH.format(encode_string(self.name()))
        response = self.rest_client.get(url, error_handler=ROLE_ERROR_HANDLER)
        resp = RoleNamesListResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.names()

    def list_binding_role_names(self) -> List[str]:
        return self._metadata_object_role_operations.list_binding_role_names()

    def grant_roles_to_user(self, role_names: List[str], user_name: str) -> User:
        """Grant roles to a user.

        Args:
            role_names: The names of the roles to grant.
            user_name: The name of the user.

        Returns:
            The updated User object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchUserException: If the user does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            user_name, "user name must not be null or empty"
        )
        req = RoleGrantRequest(role_names)
        req.validate()
        url = self.API_PERMISSIONS_USER_GRANT_PATH.format(
            encode_string(self.name()), encode_string(user_name)
        )
        response = self.rest_client.put(
            url, json=req, error_handler=PERMISSION_ERROR_HANDLER
        )
        resp = UserResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.user()

    def revoke_roles_from_user(self, role_names: List[str], user_name: str) -> User:
        """Revoke roles from a user.

        Args:
            role_names: The names of the roles to revoke.
            user_name: The name of the user.

        Returns:
            The updated User object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchUserException: If the user does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            user_name, "user name must not be null or empty"
        )
        req = RoleRevokeRequest(role_names)
        req.validate()
        url = self.API_PERMISSIONS_USER_REVOKE_PATH.format(
            encode_string(self.name()), encode_string(user_name)
        )
        response = self.rest_client.put(
            url, json=req, error_handler=PERMISSION_ERROR_HANDLER
        )
        resp = UserResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.user()

    def grant_roles_to_group(self, role_names: List[str], group_name: str) -> Group:
        """Grant roles to a group.

        Args:
            role_names: The names of the roles to grant.
            group_name: The name of the group.

        Returns:
            The updated Group object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchGroupException: If the group does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            group_name, "group name must not be null or empty"
        )
        req = RoleGrantRequest(role_names)
        req.validate()
        url = self.API_PERMISSIONS_GROUP_GRANT_PATH.format(
            encode_string(self.name()), encode_string(group_name)
        )
        response = self.rest_client.put(
            url, json=req, error_handler=PERMISSION_ERROR_HANDLER
        )
        resp = GroupResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.group()

    def revoke_roles_from_group(self, role_names: List[str], group_name: str) -> Group:
        """Revoke roles from a group.

        Args:
            role_names: The names of the roles to revoke.
            group_name: The name of the group.

        Returns:
            The updated Group object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchGroupException: If the group does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        Precondition.check_string_not_empty(
            group_name, "group name must not be null or empty"
        )
        req = RoleRevokeRequest(role_names)
        req.validate()
        url = self.API_PERMISSIONS_GROUP_REVOKE_PATH.format(
            encode_string(self.name()), encode_string(group_name)
        )
        response = self.rest_client.put(
            url, json=req, error_handler=PERMISSION_ERROR_HANDLER
        )
        resp = GroupResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.group()

    def grant_privileges_to_role(
        self,
        role_name: str,
        securable_object: SecurableObject,
        privileges: List[Privilege],
    ) -> Role:
        """Grant privileges to a role on a securable object.

        Args:
            role_name: The name of the role.
            securable_object: The securable object.
            privileges: The privileges to grant.

        Returns:
            The updated Role object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
            NoSuchMetadataObjectException: If the securable object does not exist.
            IllegalPrivilegeException: If a privilege is invalid.
        """
        Precondition.check_string_not_empty(
            role_name, "role name must not be null or empty"
        )
        privilege_dtos = [DTOConverters.to_privilege_dto(p) for p in privileges]
        req = PrivilegeGrantRequest(privilege_dtos)
        req.validate()
        url = self.API_PERMISSIONS_ROLE_GRANT_PATH.format(
            encode_string(self.name()),
            encode_string(role_name),
            encode_string(securable_object.type().name.lower()),
            encode_metadata_object_name(securable_object),
        )
        response = self.rest_client.put(
            url, json=req, error_handler=PERMISSION_ERROR_HANDLER
        )
        resp = RoleResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.role()

    def revoke_privileges_from_role(
        self,
        role_name: str,
        securable_object: SecurableObject,
        privileges: List[Privilege],
    ) -> Role:
        """Revoke privileges from a role on a securable object.

        Args:
            role_name: The name of the role.
            securable_object: The securable object.
            privileges: The privileges to revoke.

        Returns:
            The updated Role object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
            NoSuchMetadataObjectException: If the securable object does not exist.
            IllegalPrivilegeException: If a privilege is invalid.
        """
        Precondition.check_string_not_empty(
            role_name, "role name must not be null or empty"
        )
        privilege_dtos = [DTOConverters.to_privilege_dto(p) for p in privileges]
        req = PrivilegeRevokeRequest(privilege_dtos)
        req.validate()
        url = self.API_PERMISSIONS_ROLE_REVOKE_PATH.format(
            encode_string(self.name()),
            encode_string(role_name),
            encode_string(securable_object.type().name.lower()),
            encode_metadata_object_name(securable_object),
        )
        response = self.rest_client.put(
            url, json=req, error_handler=PERMISSION_ERROR_HANDLER
        )
        resp = RoleResponse.from_json(response.body, infer_missing=True)
        resp.validate()
        return resp.role()
