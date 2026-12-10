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

from gravitino.api.authorization.owner import Owner
from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_binding import TermBinding
from gravitino.api.glossary.term_link import TermLink
from gravitino.api.glossary.term_match import TermMatch
from gravitino.api.glossary.term_publication import TermPublication
from gravitino.dto.audit_dto import AuditDTO
from gravitino.dto.metadata_object_dto import MetadataObjectDTO
from gravitino.dto.authorization.owner_dto import OwnerDTO
from gravitino.utils.precondition import Precondition


def _check_names(values: object, field_name: str) -> None:
    Precondition.check_argument(
        isinstance(values, list)
        and all(isinstance(value, str) and bool(value.strip()) for value in values),
        f"{field_name} must be an array of non-blank names",
    )


@dataclass_json
@dataclass
class TermLinkDTO:
    """An external term reference on the wire."""

    _url: str = field(metadata=config(field_name="url"))
    _label: Optional[str] = field(default=None, metadata=config(field_name="label"))

    def link(self) -> TermLink:
        return TermLink(self._label, self._url)

    def validate(self) -> None:
        # TermLink construction performs the field validation.
        self.link()


@dataclass_json
@dataclass
class TermMatchDTO:
    """A lookup match reason on the wire."""

    _word: str = field(metadata=config(field_name="word"))
    _field: TermMatch.Field = field(metadata=config(field_name="field"))

    def match(self) -> TermMatch:
        return TermMatch(self._word, self._field)

    def validate(self) -> None:
        self.match()


@dataclass_json
@dataclass
class TermPublicationDTO:
    """Publication metadata on the wire. termId arrives as a JSON string."""

    _term_id: int = field(
        metadata=config(field_name="termId", decoder=lambda value: int(value))
    )
    _revision_id: int = field(metadata=config(field_name="revisionId"))
    _state: TermPublication.State = field(metadata=config(field_name="state"))
    _published_revision_id: Optional[int] = field(
        default=None, metadata=config(field_name="publishedRevisionId")
    )
    _candidate_revision_id: Optional[int] = field(
        default=None, metadata=config(field_name="candidateRevisionId")
    )

    def publication(self) -> TermPublication:
        return TermPublication(
            self._term_id,
            self._revision_id,
            self._state,
            self._published_revision_id,
            self._candidate_revision_id,
        )

    def validate(self) -> None:
        self.publication()


@dataclass_json
@dataclass
class TermBindingDTO:
    """A term binding on the wire."""

    _kind: TermBinding.Kind = field(metadata=config(field_name="kind"))
    _object: MetadataObjectDTO = field(metadata=config(field_name="object"))
    _metric: Optional[str] = field(default=None, metadata=config(field_name="metric"))

    def binding(self) -> TermBinding:
        return TermBinding(self._kind, self._object, self._metric)

    def validate(self) -> None:
        Precondition.check_argument(
            isinstance(self._kind, TermBinding.Kind),
            "Binding kind is required",
        )
        Precondition.check_argument(
            self._object is not None
            and self._object.type() is not None
            and bool((self._object.name() or "").strip()),
            "Binding object must have a type and name",
        )
        self.binding()


@dataclass_json
@dataclass
class TermDTO:  # pylint: disable=too-many-instance-attributes
    """Glossary term snapshot data returned by the server.

    Revision reads and pending-publication writes return partial snapshots, so
    collections, owner, audit, and publication may be omitted.
    """

    _name: str = field(metadata=config(field_name="name"))
    _status: GlossaryTerm.Status = field(metadata=config(field_name="status"))
    _definition: Optional[str] = field(
        default=None, metadata=config(field_name="definition")
    )
    _synonyms: list[str] = field(
        default_factory=list, metadata=config(field_name="synonyms")
    )
    _domains: list[str] = field(
        default_factory=list, metadata=config(field_name="domains")
    )
    _broader: list[str] = field(
        default_factory=list, metadata=config(field_name="broader")
    )
    _narrower: list[str] = field(
        default_factory=list, metadata=config(field_name="narrower")
    )
    _related: list[str] = field(
        default_factory=list, metadata=config(field_name="related")
    )
    _contains: list[str] = field(
        default_factory=list, metadata=config(field_name="contains")
    )
    _replaced_by: Optional[str] = field(
        default=None, metadata=config(field_name="replacedBy")
    )
    _links: list[TermLinkDTO] = field(
        default_factory=list, metadata=config(field_name="links")
    )
    _owner: Optional[OwnerDTO] = field(
        default=None, metadata=config(field_name="owner")
    )
    _source_ref: Optional[str] = field(
        default=None, metadata=config(field_name="sourceRef")
    )
    _properties: dict[str, str] = field(
        default_factory=dict, metadata=config(field_name="properties")
    )
    _version: int = field(default=0, metadata=config(field_name="version"))
    _revision_token: Optional[str] = field(
        default=None, metadata=config(field_name="revisionToken")
    )
    _audit: Optional[AuditDTO] = field(
        default=None, metadata=config(field_name="audit")
    )
    _publication: Optional[TermPublicationDTO] = field(
        default=None, metadata=config(field_name="publication")
    )
    _matched_by: list[TermMatchDTO] = field(
        default_factory=list, metadata=config(field_name="matchedBy")
    )
    _bindings: Optional[list[TermBindingDTO]] = field(
        default=None, metadata=config(field_name="bindings")
    )
    _bindings_truncated: Optional[bool] = field(
        default=None, metadata=config(field_name="bindingsTruncated")
    )

    def name(self) -> str:
        return self._name

    def definition(self) -> Optional[str]:
        return self._definition

    def synonyms(self) -> list[str]:
        return list(self._synonyms or [])

    def status(self) -> GlossaryTerm.Status:
        return self._status

    def domains(self) -> list[str]:
        return list(self._domains or [])

    def broader(self) -> list[str]:
        return list(self._broader or [])

    def narrower(self) -> list[str]:
        return list(self._narrower or [])

    def related(self) -> list[str]:
        return list(self._related or [])

    def contains(self) -> list[str]:
        return list(self._contains or [])

    def replaced_by(self) -> Optional[str]:
        return self._replaced_by

    def links(self) -> list[TermLink]:
        return [link.link() for link in self._links or []]

    def owner(self) -> Optional[Owner]:
        return self._owner

    def source_ref(self) -> Optional[str]:
        return self._source_ref

    def properties(self) -> dict[str, str]:
        return dict(self._properties or {})

    def version(self) -> int:
        return self._version

    def revision_token(self) -> Optional[str]:
        return self._revision_token

    def audit_info(self) -> Optional[AuditDTO]:
        return self._audit

    def publication(self) -> Optional[TermPublication]:
        return self._publication.publication() if self._publication else None

    def matched_by(self) -> list[TermMatch]:
        return [match.match() for match in self._matched_by or []]

    def bindings(self) -> list[TermBinding]:
        return [binding.binding() for binding in self._bindings or []]

    def bindings_included(self) -> bool:
        return self._bindings is not None

    def bindings_truncated(self) -> bool:
        return bool(self._bindings_truncated)

    def validate(self) -> None:
        Precondition.check_argument(
            isinstance(self._name, str) and bool(self._name.strip()),
            "Term response must have a name",
        )
        Precondition.check_argument(
            isinstance(self._status, GlossaryTerm.Status),
            "Term response must have a status",
        )
        for values, field_name in (
            (self._synonyms, "synonyms"),
            (self._domains, "domains"),
            (self._broader, "broader"),
            (self._narrower, "narrower"),
            (self._related, "related"),
            (self._contains, "contains"),
        ):
            if values is not None:
                _check_names(values, field_name)
        Precondition.check_argument(
            self._properties is None
            or (
                isinstance(self._properties, dict)
                and all(
                    isinstance(key, str) and isinstance(value, str)
                    for key, value in self._properties.items()
                )
            ),
            "properties must map strings to strings",
        )
        Precondition.check_argument(
            isinstance(self._version, int)
            and not isinstance(self._version, bool)
            and self._version >= 0,
            "version must be a non-negative integer",
        )
        for link in self._links or []:
            link.validate()
        for match in self._matched_by or []:
            match.validate()
        if self._publication is not None:
            self._publication.validate()
        for binding in self._bindings or []:
            binding.validate()
