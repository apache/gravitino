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

from __future__ import annotations

from types import MappingProxyType
from typing import Dict, List, Mapping, Optional

from gravitino.api.authorization.group import Group
from gravitino.api.authorization.owner import Owner
from gravitino.api.authorization.privileges import Privilege
from gravitino.api.authorization.role import Role
from gravitino.api.authorization.securable_objects import SecurableObject
from gravitino.api.authorization.user import User
from gravitino.api.catalog import Catalog
from gravitino.api.catalog_change import CatalogChange
from gravitino.api.job.job_handle import JobHandle
from gravitino.api.job.job_template import JobTemplate
from gravitino.api.job.job_template_change import JobTemplateChange
from gravitino.api.job.supports_jobs import SupportsJobs
from gravitino.api.metadata_object import MetadataObject
from gravitino.api.ontology.ontology import Ontology
from gravitino.api.ontology.ontology_change import OntologyChange
from gravitino.api.policy.policy import Policy
from gravitino.api.policy.policy_association_selector import PolicyAssociationSelector
from gravitino.api.policy.policy_operations import PolicyOperations
from gravitino.api.policy.policy_tag_association import PolicyTagAssociation
from gravitino.api.secret import SecretBinding, SecretReference
from gravitino.api.domain.domain import Domain
from gravitino.api.domain.domain_change import DomainChangeVariant
from gravitino.api.domain.domain_operations import DomainOperations
from gravitino.api.glossary.glossary_operations import GlossaryOperations
from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_binding import TermBinding
from gravitino.api.glossary.term_change import TermChangeVariant
from gravitino.api.glossary.term_spec import TermSpec
from gravitino.api.kb.article_operations import KnowledgeBaseArticleOperations
from gravitino.api.tag.tag_operations import TagOperations
from gravitino.auth.auth_data_provider import AuthDataProvider
from gravitino.client.gravitino_client_base import GravitinoClientBase
from gravitino.client.gravitino_metalake import GravitinoMetalake
from gravitino.name_identifier import NameIdentifier

from ..api.tag.tag import Tag

_EMPTY_SECRET_BINDINGS: Mapping[str, SecretBinding] = MappingProxyType({})
_EMPTY_SECRET_REFERENCES: Mapping[str, SecretReference] = MappingProxyType({})


class GravitinoClient(
    GravitinoClientBase,
    SupportsJobs,
    TagOperations,
    DomainOperations,
    GlossaryOperations,
    PolicyOperations,
):
    """Gravitino Client for a user to interact with the Gravitino API, allowing the client to list,
    load, create, and alter Catalog.

    It uses an underlying {@link RESTClient} to send HTTP requests and receive responses from the API.
    """

    _metalake: GravitinoMetalake

    def __init__(
        self,
        uri: str,
        metalake_name: str,
        check_version: bool = True,
        auth_data_provider: AuthDataProvider = None,
        request_headers: Optional[dict] = None,
        client_config: Optional[dict] = None,
    ):
        """Constructs a new GravitinoClient with the given URI, authenticator and AuthDataProvider.

        Args:
            uri: The base URI for the Gravitino API.
            metalake_name: The specified metalake name.
            auth_data_provider: The provider of the data which is used for authentication.
            request_headers: The headers to be included in the HTTP requests.
            client_config: The config properties for the HTTP Client

        Raises:
            NoSuchMetalakeException if the metalake with specified name does not exist.
        """
        super().__init__(
            uri, check_version, auth_data_provider, request_headers, client_config
        )
        with self._close_on_init_failure():
            self.check_metalake_name(metalake_name)
            self._metalake = super().load_metalake(metalake_name)

    def get_metalake(self) -> GravitinoMetalake:
        """Get the current metalake object

        Raises:
            NoSuchMetalakeException if the metalake with specified name does not exist.

        Returns:
            the GravitinoMetalake object
        """
        return self._metalake

    def article_operations(self) -> KnowledgeBaseArticleOperations:
        """Return article operations for the current metalake."""
        return self.get_metalake().article_operations()

    def list_catalogs(self) -> List[str]:
        """List catalog names in the current metalake.

        Returns:
            A list of names. Use list_catalogs_info for catalog metadata.

        Raises:
            NoSuchMetalakeException: The current metalake does not exist.
        """
        return self.get_metalake().list_catalogs()

    def list_catalogs_info(self, include_properties: bool = True) -> List[Catalog]:
        """List catalogs, optionally omitting their properties.

        Args:
            include_properties: Whether to resolve catalog properties. Defaults to True.
                False returns lightweight descriptors retaining only the in-use property and
                name, type, provider, comment, and audit information. Use them for discovery
                only. Call load_catalog before reading, comparing, or altering properties.

        Returns:
            A list of catalogs under the current metalake.

        Raises:
            NoSuchMetalakeException if the metalake does not exist.
        """
        return self.get_metalake().list_catalogs_info(include_properties)

    def load_catalog(self, name: str) -> Catalog:
        """Load a catalog by name, including its resolved properties.

        Args:
            name: Catalog name in the current metalake.

        Returns:
            The requested catalog.

        Raises:
            NoSuchCatalogException: The named catalog does not exist.
        """
        return self.get_metalake().load_catalog(name)

    def create_catalog(
        self,
        name: str,
        catalog_type: Catalog.Type,
        provider: Optional[str],
        comment: str,
        properties: Dict[str, str],
        secret_bindings: Mapping[str, SecretBinding] = _EMPTY_SECRET_BINDINGS,
        secret_references: Mapping[str, SecretReference] = _EMPTY_SECRET_REFERENCES,
    ) -> Catalog:
        """Create a catalog in the current metalake.

        Args:
            name: Name of the new catalog.
            catalog_type: Type of catalog to create.
            provider: Provider name. Pass None for a managed FILESET or MODEL catalog.
            comment: Description of the catalog.
            properties: Catalog configuration keyed by property name.
            secret_bindings: Property names mapped to secrets to store on creation.
            secret_references: Property names mapped to existing external secrets.

        Returns:
            The newly created catalog.

        Raises:
            ValueError: The name or type is missing, or the type requires a provider
                and no provider name was supplied.
            NoSuchMetalakeException: The current metalake does not exist.
            CatalogAlreadyExistsException: The catalog name is already in use.
        """
        return self.get_metalake().create_catalog(
            name,
            catalog_type,
            provider,
            comment,
            properties,
            secret_bindings,
            secret_references,
        )

    def alter_catalog(self, name: str, *changes: CatalogChange) -> Catalog:
        """Apply changes to a catalog in the current metalake.

        Args:
            name: Current catalog name.
            *changes: Catalog changes to apply in the order supplied.

        Returns:
            The updated catalog, including its new name after a rename.

        Raises:
            NoSuchCatalogException: The named catalog does not exist.
        """
        return self.get_metalake().alter_catalog(name, *changes)

    def drop_catalog(self, name: str, force: bool = False) -> bool:
        return self.get_metalake().drop_catalog(name, force)

    def enable_catalog(self, name: str):
        return self.get_metalake().enable_catalog(name)

    def disable_catalog(self, name: str):
        return self.get_metalake().disable_catalog(name)

    def test_connection(self, name: str, *changes: CatalogChange) -> None:
        """Test an existing catalog connection with optional proposed changes."""
        self.get_metalake().test_connection(name, *changes)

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

        Raises:
            ConnectionFailedException: If the catalog cannot reach its external system.
            UnsupportedOperationException: If the catalog does not define a connection probe.
            IllegalArgumentException: If the server rejects the parameters.
            ValueError: If local validation rejects the request before any HTTP call, for
                example when the catalog name is empty.
        """
        self.get_metalake().test_connection_before_create(
            name,
            catalog_type,
            provider,
            comment,
            properties,
            secret_bindings,
            secret_references,
        )

    def list_job_templates(self) -> List[JobTemplate]:
        """Lists all job templates in the current metalake.

        Returns:
            A list of JobTemplate objects representing the job templates in the metalake.
        """
        return self.get_metalake().list_job_templates()

    def register_job_template(self, job_template) -> None:
        """Register a job template with the specified job template to Gravitino. The registered
        job template will be maintained in Gravitino, allowing it to be executed later.

        Args:
            job_template: The job template to register.

        Raises:
            JobTemplateAlreadyExists: If a job template with the same name already exists.
        """
        self.get_metalake().register_job_template(job_template)

    def get_job_template(self, job_template_name: str) -> JobTemplate:
        """Retrieves a job template by its name.

        Args:
            job_template_name: The name of the job template to retrieve.

        Returns:
            The JobTemplate object corresponding to the specified name.

        Raises:
            NoSuchJobTemplateException: If no job template with the specified name exists.
        """
        return self.get_metalake().get_job_template(job_template_name)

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
            InUseException: If there are still queued or started jobs associated with this job template.
        """
        return self.get_metalake().delete_job_template(job_template_name)

    def alter_job_template(
        self, job_template_name: str, *changes: JobTemplateChange
    ) -> JobTemplate:
        """Alters a job template with the specified changes.

        Args:
            job_template_name: The name of the job template to alter.
            changes: The changes to apply to the job template.

        Returns:
            The altered JobTemplate object.

        Raises:
            NoSuchJobTemplateException: If no job template with the specified name exists.
            IllegalArgumentException: If any of the changes cannot be applied.
        """
        return self.get_metalake().alter_job_template(job_template_name, *changes)

    def list_jobs(self, job_template_name: str = None) -> List[JobHandle]:
        """Lists all the jobs in the current metalake.

        Args:
            job_template_name: Optional; if provided, filters the jobs by the specified job template name.

        Returns:
            A list of JobHandle objects representing the jobs in the metalake.
        """
        return self.get_metalake().list_jobs(job_template_name)

    def get_job(self, job_id: str, include_output: bool = False) -> JobHandle:
        """Retrieves a job by its ID, optionally including its captured stdout/stderr output.

        Args:
            job_id: The ID of the job to retrieve.
            include_output: Whether to also fetch and populate the job's stdout/stderr output.

        Returns:
            The JobHandle object corresponding to the specified job ID.

        Raises:
            NoSuchJobException: If no job with the specified ID exists.
        """
        return self.get_metalake().get_job(job_id, include_output)

    def run_job(self, job_template_name: str, job_conf: Dict[str, str]) -> JobHandle:
        """Runs a job using the specified job template and configuration.

        Args:
            job_template_name: The name of the job template to use for running the job.
            job_conf: A dictionary containing the configuration for the job.

        Returns:
            A JobHandle object representing the started job.

        Raises:
            NoSuchJobTemplateException: If no job template with the specified name exists.
        """
        return self.get_metalake().run_job(job_template_name, job_conf)

    def cancel_job(self, job_id: str) -> JobHandle:
        """Cancels a job by its ID.

        Args:
            job_id: The ID of the job to cancel.

        Returns:
            The JobHandle object representing the cancelled job.

        Raises:
            NoSuchJobException: If no job with the specified ID exists.
        """
        return self.get_metalake().cancel_job(job_id)

    def list_ontologies(self) -> list[str]:
        """List the visible ontologies in the current metalake."""
        return self.get_metalake().list_ontologies()

    def load_ontology(self, name: str) -> Ontology:
        """Load the current ontology by name."""
        return self.get_metalake().load_ontology(name)

    def create_ontology(
        self,
        name: str,
        comment: str | None,
        definition: dict,
        properties: dict[str, str] | None = None,
    ) -> Ontology:
        """Create an ontology from a Gravitino definition."""
        return self.get_metalake().create_ontology(
            name, comment, definition, properties
        )

    def import_ontology(self, document: str, document_format: str = "yaml") -> Ontology:
        """Create an ontology from an Ossie document."""
        return self.get_metalake().import_ontology(document, document_format)

    def export_ontology(self, name: str, document_format: str = "yaml") -> str:
        """Export an ontology in the requested Ossie format."""
        return self.get_metalake().export_ontology(name, document_format)

    def alter_ontology(self, name: str, *changes: OntologyChange) -> Ontology:
        """Apply ontology changes in order."""
        return self.get_metalake().alter_ontology(name, *changes)

    def drop_ontology(self, name: str) -> bool:
        """Drop an ontology and return whether it existed."""
        return self.get_metalake().drop_ontology(name)

    def list_ontology_mappings(self, name: str) -> list[NameIdentifier]:
        """List the visible mappings that reference an ontology."""
        return self.get_metalake().list_ontology_mappings(name)

    # Tag operations
    def list_tags(self) -> list[str]:
        """List all the tag names under a metalake.

        Returns:
            list[str]: The list of tag names.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_tags()

    def list_tags_info(self) -> list[Tag]:
        """
        List tags information under a metalake.

        Returns:
            list[Tag]: The list of tag information.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_tags_info()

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
        return self.get_metalake().get_tag(tag_name)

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
        return self.get_metalake().create_tag(
            tag_name, comment, properties, allowed_values
        )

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
        return self.get_metalake().alter_tag(tag_name, *changes)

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
        return self.get_metalake().delete_tag(tag_name)

    def list_policy_associations_for_tag(self, tag_name) -> list[PolicyTagAssociation]:
        """
        List the policy associations of a tag under a metalake.

        Args:
            tag_name (str): The name of the tag.

        Returns:
            list[PolicyTagAssociation]: The policy associations of the tag.
        """
        return self.get_metalake().list_policy_associations_for_tag(tag_name)

    def add_policy_for_tag(
        self, tag_name, policy_name, selector: PolicyAssociationSelector = None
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
        """
        return self.get_metalake().add_policy_for_tag(tag_name, policy_name, selector)

    def remove_policy_from_tag(self, tag_name, policy_name) -> None:
        """
        Remove the association between a policy and a tag under a metalake.

        Args:
            tag_name (str): The name of the tag.
            policy_name (str): The name of the policy.
        """
        return self.get_metalake().remove_policy_from_tag(tag_name, policy_name)

    # Policy operations
    def list_policies(self) -> list[str]:
        """List all the policy names under a metalake.

        Returns:
            list[str]: The list of policy names.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_policies()

    def list_policy_infos(self) -> list[Policy]:
        """
        List policies information under a metalake.

        Returns:
            list[Policy]: The list of policy information.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_policy_infos()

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
        return self.get_metalake().get_policy(policy_name)

    def create_policy(
        self, policy_name, policy_type, comment, enabled, content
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
        return self.get_metalake().create_policy(
            policy_name, policy_type, comment, enabled, content
        )

    def enable_policy(self, policy_name) -> None:
        """
        Enable a policy under a metalake.

        Args:
            policy_name (str): The name of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        return self.get_metalake().enable_policy(policy_name)

    def disable_policy(self, policy_name) -> None:
        """
        Disable a policy under a metalake.

        Args:
            policy_name (str): The name of the policy.

        Raises:
            NoSuchPolicyException: If the policy does not exist.
        """
        return self.get_metalake().disable_policy(policy_name)

    def alter_policy(self, policy_name, *changes) -> Policy:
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
        return self.get_metalake().alter_policy(policy_name, *changes)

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
        return self.get_metalake().delete_policy(policy_name)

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
        return self.get_metalake().list_tag_associations_for_policy(policy_name)

    # Owner operations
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
        return self.get_metalake().get_owner(metadata_object)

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
        self.get_metalake().set_owner(metadata_object, owner_name, owner_type)

    # User operations

    def add_user(self, user: str) -> User:
        """Add a user to the metalake.

        Args:
            user: The name of the user.

        Returns:
            The added User object.

        Raises:
            UserAlreadyExistsException: If a user with the same name already exists.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().add_user(user)

    def remove_user(self, user: str) -> bool:
        """Remove a user from the metalake.

        Args:
            user: The name of the user.

        Returns:
            True if the user was removed, False if the user did not exist.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().remove_user(user)

    def get_user(self, user: str) -> User:
        """Get a user by name from the metalake.

        Args:
            user: The name of the user.

        Returns:
            The User object.

        Raises:
            NoSuchUserException: If the user does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().get_user(user)

    def list_users(self) -> list[User]:
        """List all users with details under the metalake.

        Returns:
            A list of User objects.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_users()

    def list_user_names(self) -> list[str]:
        """List all user names under the metalake.

        Returns:
            A list of user name strings.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_user_names()

    # Group operations

    def add_group(self, group: str) -> Group:
        """Add a group to the metalake.

        Args:
            group: The name of the group.

        Returns:
            The added Group object.

        Raises:
            GroupAlreadyExistsException: If a group with the same name already exists.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().add_group(group)

    def remove_group(self, group: str) -> bool:
        """Remove a group from the metalake.

        Args:
            group: The name of the group.

        Returns:
            True if the group was removed, False if the group did not exist.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().remove_group(group)

    def get_group(self, group: str) -> Group:
        """Get a group by name from the metalake.

        Args:
            group: The name of the group.

        Returns:
            The Group object.

        Raises:
            NoSuchGroupException: If the group does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().get_group(group)

    def list_groups(self) -> list[Group]:
        """List all groups with details under the metalake.

        Returns:
            A list of Group objects.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_groups()

    def list_group_names(self) -> list[str]:
        """List all group names under the metalake.

        Returns:
            A list of group name strings.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_group_names()

    # Role operations

    def create_role(
        self,
        role_name: str,
        properties: Optional[Dict[str, str]] = None,
        securable_objects: Optional[List[SecurableObject]] = None,
    ) -> Role:
        """Create a new role under the metalake.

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
        return self.get_metalake().create_role(role_name, properties, securable_objects)

    def get_role(self, role_name: str) -> Role:
        """Get a role by name from the metalake.

        Args:
            role_name: The name of the role.

        Returns:
            The Role object.

        Raises:
            NoSuchRoleException: If the role does not exist.
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().get_role(role_name)

    def delete_role(self, role_name: str) -> bool:
        """Delete a role from the metalake.

        Args:
            role_name: The name of the role.

        Returns:
            True if the role was deleted, False otherwise.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().delete_role(role_name)

    def list_role_names(self) -> list[str]:
        """List all role names under the metalake.

        Returns:
            A list of role name strings.

        Raises:
            NoSuchMetalakeException: If the metalake does not exist.
        """
        return self.get_metalake().list_role_names()

    # Grant/Revoke operations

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
        return self.get_metalake().grant_roles_to_user(role_names, user_name)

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
        return self.get_metalake().revoke_roles_from_user(role_names, user_name)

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
        return self.get_metalake().grant_roles_to_group(role_names, group_name)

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
        return self.get_metalake().revoke_roles_from_group(role_names, group_name)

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
        return self.get_metalake().grant_privileges_to_role(
            role_name, securable_object, privileges
        )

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
        return self.get_metalake().revoke_privileges_from_role(
            role_name, securable_object, privileges
        )

    def list_domains(self) -> list[str]:
        """List visible domains in the current metalake."""
        return self.get_metalake().list_domains()

    def list_domains_info(self) -> list[Domain]:
        """List visible domain snapshots in the current metalake."""
        return self.get_metalake().list_domains_info()

    def get_domain(self, name: str) -> Domain:
        """Load a domain; absent or hidden drafts raise NoSuchDomainException."""
        return self.get_metalake().get_domain(name)

    def create_domain(
        self,
        name: str,
        comment: Optional[str],
        properties: Optional[dict[str, str]],
        backing_tag: str,
        create_backing_tag: bool,
    ) -> Domain:
        """Create a draft top-level domain with an explicit new or existing tag."""
        return self.get_metalake().create_domain(
            name, comment, properties, backing_tag, create_backing_tag
        )

    def alter_domain(self, name: str, *changes: DomainChangeVariant) -> Domain:
        """Alter the named domain and return a new snapshot."""
        return self.get_metalake().alter_domain(name, *changes)

    def delete_domain(self, name: str) -> bool:
        """Delete a draft domain, preserving its backing tag and object tags.

        Return False if the domain is missing or hidden from the caller.
        A published domain raises IllegalArgumentException, even if it has members.
        A draft with subdomains, glossary terms, or Knowledge Base Articles raises
        NonEmptyDomainException.
        """
        return self.get_metalake().delete_domain(name)

    def list_terms(self) -> list[str]:
        """List visible glossary term names in the current metalake."""
        return self.get_metalake().list_terms()

    def list_terms_info(self) -> list[GlossaryTerm]:
        """List visible glossary term snapshots in the current metalake."""
        return self.get_metalake().list_terms_info()

    def get_term(
        self, name: str, status: Optional[GlossaryTerm.Status] = None
    ) -> GlossaryTerm:
        """Load a glossary term; absent or hidden terms raise NoSuchTermException."""
        return self.get_metalake().get_term(name, status)

    def create_term(self, spec: TermSpec) -> GlossaryTerm:
        """Create a glossary term in the current metalake."""
        return self.get_metalake().create_term(spec)

    def alter_term(
        self,
        name: str,
        *changes: TermChangeVariant,
        expected_revision: Optional[str] = None,
    ) -> GlossaryTerm:
        """Alter a glossary term and return the new snapshot."""
        return self.get_metalake().alter_term(
            name, *changes, expected_revision=expected_revision
        )

    def drop_term(self, name: str) -> bool:
        """Drop a glossary term. Return False when it is missing or hidden."""
        return self.get_metalake().drop_term(name)

    def match_terms(
        self,
        words,
        domain: Optional[str] = None,
        include_bindings: bool = False,
    ) -> list[GlossaryTerm]:
        """Look up business words by glossary term name or synonym."""
        return self.get_metalake().match_terms(words, domain, include_bindings)

    def list_term_relations(
        self,
        name: str,
        direction: GlossaryOperations.RelationDirection,
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[GlossaryTerm]:
        """List visible direct neighbours of a glossary term."""
        return self.get_metalake().list_term_relations(name, direction, status)

    def get_term_hierarchy(
        self,
        name: str,
        direction: GlossaryOperations.HierarchyDirection = (
            GlossaryOperations.HierarchyDirection.NARROWER
        ),
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[GlossaryTerm]:
        """Walk a glossary term hierarchy, excluding the root itself."""
        return self.get_metalake().get_term_hierarchy(name, direction, status)

    def list_term_revisions(
        self,
        name: str,
        before_revision_id: Optional[int] = None,
        limit: int = 100,
    ) -> list[int]:
        """List visible glossary term revision IDs, newest first."""
        return self.get_metalake().list_term_revisions(name, before_revision_id, limit)

    def get_term_revision(self, name: str, revision_id: int) -> GlossaryTerm:
        """Read an exact historical revision of a glossary term."""
        return self.get_metalake().get_term_revision(name, revision_id)

    def list_term_bindings(
        self,
        name: str,
        kind: Optional[TermBinding.Kind] = None,
        types: Optional[list[MetadataObject.Type]] = None,
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[TermBinding]:
        """List visible objects and metrics bound to a glossary term."""
        return self.get_metalake().list_term_bindings(name, kind, types, status)
