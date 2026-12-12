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

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Optional

from dataclasses_json import config, dataclass_json

from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_change import TermChange, TermChangeVariant
from gravitino.dto.glossary_dto import TermLinkDTO
from gravitino.rest.rest_message import RESTRequest
from gravitino.utils.precondition import Precondition


@dataclass_json
@dataclass
class TermUpdateRequestBase(RESTRequest, ABC):
    """Base class for one typed term edit."""

    _type: str = field(init=False, metadata=config(field_name="@type"))

    @abstractmethod
    def term_change(self) -> TermChangeVariant:
        """Return the API change represented by this update."""
        raise NotImplementedError


class TermUpdateRequest:
    """Request to update a glossary term."""

    @dataclass_json
    @dataclass
    class RenameTermRequest(TermUpdateRequestBase):
        """The rename term update."""

        _new_name: str = field(metadata=config(field_name="newName"))

        def __post_init__(self) -> None:
            self._type = "rename"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._new_name, str) and bool(self._new_name.strip()),
                "newName must not be blank",
            )

        @property
        def new_name(self) -> str:
            return self._new_name

        def term_change(self) -> TermChangeVariant:
            return TermChange.rename(self._new_name)

    @dataclass_json
    @dataclass
    class UpdateDefinitionRequest(TermUpdateRequestBase):
        """The updateDefinition term update."""

        _new_definition: Optional[str] = field(
            metadata=config(field_name="newDefinition")
        )

        def __post_init__(self) -> None:
            self._type = "updateDefinition"

        def validate(self) -> None:
            Precondition.check_argument(
                self._new_definition is None or isinstance(self._new_definition, str),
                "newDefinition must be a string or None",
            )

        @property
        def new_definition(self) -> Optional[str]:
            return self._new_definition

        def term_change(self) -> TermChangeVariant:
            return TermChange.update_definition(self._new_definition)

    @dataclass_json
    @dataclass
    class SetStatusRequest(TermUpdateRequestBase):
        """The setStatus term update."""

        _status: GlossaryTerm.Status = field(metadata=config(field_name="status"))

        def __post_init__(self) -> None:
            self._type = "setStatus"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._status, GlossaryTerm.Status),
                "status must be a GlossaryTerm.Status",
            )

        @property
        def status(self) -> GlossaryTerm.Status:
            return self._status

        def term_change(self) -> TermChangeVariant:
            return TermChange.set_status(self._status)

    @dataclass_json
    @dataclass
    class AddSynonymRequest(TermUpdateRequestBase):
        """The addSynonym term update."""

        _synonym: str = field(metadata=config(field_name="synonym"))

        def __post_init__(self) -> None:
            self._type = "addSynonym"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._synonym, str) and bool(self._synonym.strip()),
                "synonym must not be blank",
            )

        @property
        def synonym(self) -> str:
            return self._synonym

        def term_change(self) -> TermChangeVariant:
            return TermChange.add_synonym(self._synonym)

    @dataclass_json
    @dataclass
    class RemoveSynonymRequest(TermUpdateRequestBase):
        """The removeSynonym term update."""

        _synonym: str = field(metadata=config(field_name="synonym"))

        def __post_init__(self) -> None:
            self._type = "removeSynonym"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._synonym, str) and bool(self._synonym.strip()),
                "synonym must not be blank",
            )

        @property
        def synonym(self) -> str:
            return self._synonym

        def term_change(self) -> TermChangeVariant:
            return TermChange.remove_synonym(self._synonym)

    @dataclass_json
    @dataclass
    class AddDomainRequest(TermUpdateRequestBase):
        """The addDomain term update."""

        _domain: str = field(metadata=config(field_name="domain"))

        def __post_init__(self) -> None:
            self._type = "addDomain"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._domain, str) and bool(self._domain.strip()),
                "domain must not be blank",
            )

        @property
        def domain(self) -> str:
            return self._domain

        def term_change(self) -> TermChangeVariant:
            return TermChange.add_domain(self._domain)

    @dataclass_json
    @dataclass
    class RemoveDomainRequest(TermUpdateRequestBase):
        """The removeDomain term update."""

        _domain: str = field(metadata=config(field_name="domain"))

        def __post_init__(self) -> None:
            self._type = "removeDomain"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._domain, str) and bool(self._domain.strip()),
                "domain must not be blank",
            )

        @property
        def domain(self) -> str:
            return self._domain

        def term_change(self) -> TermChangeVariant:
            return TermChange.remove_domain(self._domain)

    @dataclass_json
    @dataclass
    class AddContainsRequest(TermUpdateRequestBase):
        """The addContains term update."""

        _contained: str = field(metadata=config(field_name="contained"))

        def __post_init__(self) -> None:
            self._type = "addContains"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._contained, str) and bool(self._contained.strip()),
                "contained must not be blank",
            )

        @property
        def contained(self) -> str:
            return self._contained

        def term_change(self) -> TermChangeVariant:
            return TermChange.add_contains(self._contained)

    @dataclass_json
    @dataclass
    class RemoveContainsRequest(TermUpdateRequestBase):
        """The removeContains term update."""

        _contained: str = field(metadata=config(field_name="contained"))

        def __post_init__(self) -> None:
            self._type = "removeContains"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._contained, str) and bool(self._contained.strip()),
                "contained must not be blank",
            )

        @property
        def contained(self) -> str:
            return self._contained

        def term_change(self) -> TermChangeVariant:
            return TermChange.remove_contains(self._contained)

    @dataclass_json
    @dataclass
    class SetReplacementRequest(TermUpdateRequestBase):
        """The setReplacement term update."""

        _replacement: str = field(metadata=config(field_name="replacement"))

        def __post_init__(self) -> None:
            self._type = "setReplacement"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._replacement, str) and bool(self._replacement.strip()),
                "replacement must not be blank",
            )

        @property
        def replacement(self) -> str:
            return self._replacement

        def term_change(self) -> TermChangeVariant:
            return TermChange.set_replacement(self._replacement)

    @dataclass_json
    @dataclass
    class ClearReplacementRequest(TermUpdateRequestBase):
        """The clearReplacement term update."""

        _replacement: str = field(metadata=config(field_name="replacement"))

        def __post_init__(self) -> None:
            self._type = "clearReplacement"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._replacement, str) and bool(self._replacement.strip()),
                "replacement must not be blank",
            )

        @property
        def replacement(self) -> str:
            return self._replacement

        def term_change(self) -> TermChangeVariant:
            return TermChange.clear_replacement(self._replacement)

    @dataclass_json
    @dataclass
    class AddBroaderRequest(TermUpdateRequestBase):
        """The addBroader term update."""

        _broader: str = field(metadata=config(field_name="broader"))

        def __post_init__(self) -> None:
            self._type = "addBroader"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._broader, str) and bool(self._broader.strip()),
                "broader must not be blank",
            )

        @property
        def broader(self) -> str:
            return self._broader

        def term_change(self) -> TermChangeVariant:
            return TermChange.add_broader(self._broader)

    @dataclass_json
    @dataclass
    class RemoveBroaderRequest(TermUpdateRequestBase):
        """The removeBroader term update."""

        _broader: str = field(metadata=config(field_name="broader"))

        def __post_init__(self) -> None:
            self._type = "removeBroader"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._broader, str) and bool(self._broader.strip()),
                "broader must not be blank",
            )

        @property
        def broader(self) -> str:
            return self._broader

        def term_change(self) -> TermChangeVariant:
            return TermChange.remove_broader(self._broader)

    @dataclass_json
    @dataclass
    class AddRelatedRequest(TermUpdateRequestBase):
        """The addRelated term update."""

        _related: str = field(metadata=config(field_name="related"))

        def __post_init__(self) -> None:
            self._type = "addRelated"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._related, str) and bool(self._related.strip()),
                "related must not be blank",
            )

        @property
        def related(self) -> str:
            return self._related

        def term_change(self) -> TermChangeVariant:
            return TermChange.add_related(self._related)

    @dataclass_json
    @dataclass
    class RemoveRelatedRequest(TermUpdateRequestBase):
        """The removeRelated term update."""

        _related: str = field(metadata=config(field_name="related"))

        def __post_init__(self) -> None:
            self._type = "removeRelated"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._related, str) and bool(self._related.strip()),
                "related must not be blank",
            )

        @property
        def related(self) -> str:
            return self._related

        def term_change(self) -> TermChangeVariant:
            return TermChange.remove_related(self._related)

    @dataclass_json
    @dataclass
    class UpdateLinksRequest(TermUpdateRequestBase):
        """The updateLinks term update."""

        _links: list[TermLinkDTO] = field(metadata=config(field_name="links"))

        def __post_init__(self) -> None:
            self._type = "updateLinks"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._links, list), "links must be an array"
            )
            for link in self._links:
                link.validate()

        @property
        def links(self) -> list[TermLinkDTO]:
            return self._links

        def term_change(self) -> TermChangeVariant:
            return TermChange.update_links(tuple(link.link() for link in self._links))

    @dataclass_json
    @dataclass
    class SetSourceRefRequest(TermUpdateRequestBase):
        """The setSourceRef term update."""

        _source_ref: Optional[str] = field(metadata=config(field_name="sourceRef"))

        def __post_init__(self) -> None:
            self._type = "setSourceRef"

        def validate(self) -> None:
            Precondition.check_argument(
                self._source_ref is None or isinstance(self._source_ref, str),
                "sourceRef must be a string or None",
            )

        @property
        def source_ref(self) -> Optional[str]:
            return self._source_ref

        def term_change(self) -> TermChangeVariant:
            return TermChange.set_source_ref(self._source_ref)

    @dataclass_json
    @dataclass
    class SetPropertyRequest(TermUpdateRequestBase):
        """The setProperty term update."""

        _property_name: str = field(metadata=config(field_name="property"))
        _value: str = field(metadata=config(field_name="value"))

        def __post_init__(self) -> None:
            self._type = "setProperty"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._property_name, str)
                and bool(self._property_name.strip()),
                "property must not be blank",
            )
            Precondition.check_argument(
                isinstance(self._value, str), "value must be a string"
            )

        @property
        def property_name(self) -> str:
            return self._property_name

        @property
        def value(self) -> str:
            return self._value

        def term_change(self) -> TermChangeVariant:
            return TermChange.set_property(self._property_name, self._value)

    @dataclass_json
    @dataclass
    class RemovePropertyRequest(TermUpdateRequestBase):
        """The removeProperty term update."""

        _property_name: str = field(metadata=config(field_name="property"))

        def __post_init__(self) -> None:
            self._type = "removeProperty"

        def validate(self) -> None:
            Precondition.check_argument(
                isinstance(self._property_name, str)
                and bool(self._property_name.strip()),
                "property must not be blank",
            )

        @property
        def property_name(self) -> str:
            return self._property_name

        def term_change(self) -> TermChangeVariant:
            return TermChange.remove_property(self._property_name)
