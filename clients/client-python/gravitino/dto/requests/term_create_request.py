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

from dataclasses import dataclass, field
from typing import Optional

from dataclasses_json import config, dataclass_json

from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_spec import TermSpec
from gravitino.dto.glossary_dto import TermLinkDTO
from gravitino.rest.rest_message import RESTRequest
from gravitino.utils.precondition import Precondition


@dataclass_json
@dataclass
class TermCreateRequest(RESTRequest):  # pylint: disable=too-many-instance-attributes
    """Create a glossary term and its initial relationships atomically."""

    _name: str = field(metadata=config(field_name="name"))
    _definition: Optional[str] = field(
        default=None, metadata=config(field_name="definition")
    )
    _synonyms: list[str] = field(
        default_factory=list, metadata=config(field_name="synonyms")
    )
    # The server rejects an explicit null status; omit the key when unset.
    _status: Optional[GlossaryTerm.Status] = field(
        default=None,
        metadata=config(field_name="status", exclude=lambda value: value is None),
    )
    _domains: list[str] = field(
        default_factory=list, metadata=config(field_name="domains")
    )
    _broader: list[str] = field(
        default_factory=list, metadata=config(field_name="broader")
    )
    _related: list[str] = field(
        default_factory=list, metadata=config(field_name="related")
    )
    _contains: list[str] = field(
        default_factory=list, metadata=config(field_name="contains")
    )
    _links: list[TermLinkDTO] = field(
        default_factory=list, metadata=config(field_name="links")
    )
    _source_ref: Optional[str] = field(
        default=None, metadata=config(field_name="sourceRef")
    )
    _properties: dict[str, str] = field(
        default_factory=dict, metadata=config(field_name="properties")
    )

    @staticmethod
    def from_spec(spec: TermSpec) -> "TermCreateRequest":
        """Build a create request from a term specification."""
        return TermCreateRequest(
            spec.name,
            spec.definition,
            list(spec.synonyms),
            spec.status,
            list(spec.domains),
            list(spec.broader),
            list(spec.related),
            list(spec.contains),
            [TermLinkDTO(link.url, link.label) for link in spec.links],
            spec.source_ref,
            dict(spec.properties),
        )

    def validate(self) -> None:
        Precondition.check_argument(
            isinstance(self._name, str) and bool(self._name.strip()),
            "name must not be blank",
        )
        Precondition.check_argument(
            self._status is None or isinstance(self._status, GlossaryTerm.Status),
            "status must be a GlossaryTerm.Status or None",
        )
        for values, field_name in (
            (self._synonyms, "synonyms"),
            (self._domains, "domains"),
            (self._broader, "broader"),
            (self._related, "related"),
            (self._contains, "contains"),
        ):
            Precondition.check_argument(
                isinstance(values, list)
                and all(
                    isinstance(value, str) and bool(value.strip()) for value in values
                ),
                f"{field_name} must be an array of non-blank names",
            )
        Precondition.check_argument(
            isinstance(self._properties, dict)
            and all(
                isinstance(key, str) and isinstance(value, str)
                for key, value in self._properties.items()
            ),
            "properties must map strings to strings",
        )
        for link in self._links:
            link.validate()
