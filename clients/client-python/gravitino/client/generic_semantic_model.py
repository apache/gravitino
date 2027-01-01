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

from datetime import datetime
from typing import Optional

from gravitino.api.audit import Audit
from gravitino.api.metadata_object import MetadataObject
from gravitino.api.metadata_objects import MetadataObjects
from gravitino.api.policy.policy import Policy
from gravitino.api.policy.policy_list import PolicyList
from gravitino.api.policy.supports_policies import SupportsPolicies
from gravitino.api.semantic.semantic_model import SemanticModel
from gravitino.api.semantic.semantic_model_definition import SemanticModelDefinition
from gravitino.api.semantic.semantic_model_revision import SemanticModelStatus
from gravitino.api.domain.domain import Domain
from gravitino.api.domain.supports_domains import SupportsDomains
from gravitino.client.metadata_object_domain_operations import (
    MetadataObjectDomainOperations,
)
from gravitino.api.glossary.supports_metric_terms import SupportsMetricTerms
from gravitino.api.glossary.supports_terms import SupportsTerms
from gravitino.api.tag.supports_tags import SupportsTags
from gravitino.api.tag.tag import Tag
from gravitino.api.tag.tag_list import TagList
from gravitino.client.metadata_object_policy_operations import (
    MetadataObjectPolicyOperations,
)
from gravitino.client.metadata_object_tag_operations import MetadataObjectTagOperations
from gravitino.client.metadata_object_metric_term_operations import (
    MetadataObjectMetricTermOperations,
)
from gravitino.client.metadata_object_term_operations import (
    MetadataObjectTermOperations,
)
from gravitino.client.ontology_operations import SupportsOntologyMappings
from gravitino.dto.semantic.semantic_model_dto import SemanticModelDTO
from gravitino.namespace import Namespace
from gravitino.utils import HTTPClient


class GenericSemanticModel(
    SemanticModel,
    SupportsTags,
    SupportsTerms,
    SupportsMetricTerms,
    SupportsDomains,
    SupportsPolicies,
):  # pylint: disable=too-many-ancestors,too-many-instance-attributes
    """An immutable client-side Semantic Model returned by the Gravitino REST API."""

    def __init__(
        self,
        semantic_model_dto: SemanticModelDTO,
        rest_client: HTTPClient,
        semantic_model_ns: Namespace,
    ):
        """Create a GenericSemanticModel from a SemanticModelDTO.

        Args:
            semantic_model_dto (SemanticModelDTO): The Semantic Model DTO.
            rest_client (HTTPClient): The REST client for tag operations.
            semantic_model_ns (Namespace): The full metalake.catalog.schema namespace.
        """
        self._name = semantic_model_dto.name()
        self._mapping_operations = SupportsOntologyMappings(
            rest_client, semantic_model_ns, self._name
        )
        self._comment = semantic_model_dto.comment()
        self._definition = semantic_model_dto.definition()
        self._properties = dict(semantic_model_dto.properties())
        self._audit = semantic_model_dto.audit_info()
        self._revision = semantic_model_dto.revision()
        self._status = semantic_model_dto.status()
        self._published_by = semantic_model_dto.published_by()
        self._published_at = semantic_model_dto.published_at()
        model_object = MetadataObjects.of(
            [semantic_model_ns.level(1), semantic_model_ns.level(2), self._name],
            MetadataObject.Type.SEMANTIC_MODEL,
        )
        self._object_domain_operations = MetadataObjectDomainOperations(
            semantic_model_ns.level(0), model_object, rest_client
        )
        self._model_tag_operations = MetadataObjectTagOperations(
            semantic_model_ns.level(0), model_object, rest_client
        )
        self._model_term_operations = MetadataObjectTermOperations(
            semantic_model_ns.level(0), model_object, rest_client
        )
        self._model_metric_term_operations = MetadataObjectMetricTermOperations(
            semantic_model_ns.level(0), model_object, rest_client
        )
        self._model_policy_operations = MetadataObjectPolicyOperations(
            semantic_model_ns.level(0), model_object, rest_client
        )

    def name(self) -> str:
        return self._name

    def comment(self) -> Optional[str]:
        return self._comment

    def definition(self) -> SemanticModelDefinition:
        return self._definition

    def properties(self) -> dict[str, str]:
        return dict(self._properties)

    def audit_info(self) -> Audit:
        return self._audit

    def revision(self) -> int:
        return self._revision

    def status(self) -> Optional[SemanticModelStatus]:
        return self._status

    def published_by(self) -> Optional[str]:
        return self._published_by

    def published_at(self) -> Optional[datetime]:
        return self._published_at

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, GenericSemanticModel):
            return False
        return (
            self._name == other.name()
            and self._comment == other.comment()
            and self._definition == other.definition()
            and self._properties == other.properties()
            and self._audit == other.audit_info()
            and self._revision == other.revision()
            and self._status == other.status()
            and self._published_by == other.published_by()
            and self._published_at == other.published_at()
        )

    def __hash__(self) -> int:
        return hash(
            (self._name, self._comment, self._definition, self._revision, self._status)
        )

    def __repr__(self) -> str:
        return (
            f"GenericSemanticModel(name={self._name!r}, comment={self._comment!r}, "
            f"definition={self._definition!r}, properties={self._properties!r}, "
            f"audit={self._audit!r})"
        )

    def supports_ontology_mappings(self) -> SupportsOntologyMappings:
        """Returns the mapping operations for this semantic model."""
        return self._mapping_operations

    def supports_tags(self) -> SupportsTags:
        return self

    def supports_terms(self) -> SupportsTerms:
        return self

    def list_terms(self) -> list[str]:
        return self._model_term_operations.list_terms()

    def list_terms_info(self) -> list:
        return self._model_term_operations.list_terms_info()

    def associate_terms(
        self, terms_to_add: list[str], terms_to_remove: list[str]
    ) -> list[str]:
        return self._model_term_operations.associate_terms(
            terms_to_add, terms_to_remove
        )

    def supports_metric_terms(self) -> SupportsMetricTerms:
        return self

    def list_metric_terms(self, metric: str) -> list[str]:
        return self._model_metric_term_operations.list_metric_terms(metric)

    def list_metric_terms_info(self, metric: str) -> list:
        return self._model_metric_term_operations.list_metric_terms_info(metric)

    def associate_metric_terms(
        self, metric: str, terms_to_add: list[str], terms_to_remove: list[str]
    ) -> list[str]:
        return self._model_metric_term_operations.associate_metric_terms(
            metric, terms_to_add, terms_to_remove
        )

    def list_policies(self) -> list[str]:
        return self._model_policy_operations.list_policies()

    def list_policies_with_visibility(self) -> PolicyList[str]:
        return self._model_policy_operations.list_policies_with_visibility()

    def list_policy_infos(self) -> list[Policy]:
        return self._model_policy_operations.list_policy_infos()

    def list_policy_infos_with_visibility(self) -> PolicyList[Policy]:
        return self._model_policy_operations.list_policy_infos_with_visibility()

    def supports_policies(self) -> SupportsPolicies:
        return self

    def list_tags(self) -> list[str]:
        return self._model_tag_operations.list_tags()

    def list_tags_with_visibility(self) -> TagList[str]:
        return self._model_tag_operations.list_tags_with_visibility()

    def list_tags_info(self) -> list[Tag]:
        return self._model_tag_operations.list_tags_info()

    def list_tags_info_with_visibility(self) -> TagList[Tag]:
        return self._model_tag_operations.list_tags_info_with_visibility()

    def get_tag(self, name: str) -> Tag:
        return self._model_tag_operations.get_tag(name)

    def assign_tags(
        self,
        tags_to_add: list[str | dict[str, str | None]] | None = None,
        tags_to_remove: list[str | dict[str, str | None]] | None = None,
    ) -> list[str]:
        return self._model_tag_operations.assign_tags(tags_to_add, tags_to_remove)

    def associate_tags(
        self, tags_to_add: list[str], tags_to_remove: list[str]
    ) -> list[str]:
        return self._model_tag_operations.associate_tags(tags_to_add, tags_to_remove)

    def supports_domains(self) -> SupportsDomains:
        return self

    def list_domains(self) -> list[str]:
        return self._object_domain_operations.list_domains()

    def list_domains_info(self) -> list[Domain]:
        return self._object_domain_operations.list_domains_info()
