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

from copy import deepcopy
from typing import Optional

from gravitino.api.audit import Audit
from gravitino.api.authorization.owner import Owner
from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_binding import TermBinding
from gravitino.api.glossary.term_link import TermLink
from gravitino.api.glossary.term_match import TermMatch
from gravitino.api.glossary.term_publication import TermPublication
from gravitino.dto.glossary_dto import TermDTO
from gravitino.utils.http_client import HTTPClient


class GenericGlossaryTerm(GlossaryTerm):
    """A glossary term snapshot returned by the Gravitino REST API."""

    def __init__(self, metalake: str, term_dto: TermDTO, client: HTTPClient) -> None:
        self._metalake = metalake
        self._term = deepcopy(term_dto)
        self._client = client

    def _snapshot_fields(self) -> tuple:
        return (
            self._metalake,
            self.name(),
            self.definition(),
            tuple(self.synonyms()),
            self.status(),
            tuple(self.domains()),
            tuple(self.broader()),
            tuple(self.narrower()),
            tuple(self.related()),
            tuple(self.contains()),
            self.replaced_by(),
            tuple(self.links()),
            (
                (self.owner().name(), self.owner().type())
                if self.owner() is not None
                else None
            ),
            self.source_ref(),
            frozenset(self.properties().items()),
            self.version(),
            self.revision_token(),
            deepcopy(self.audit_info()),
            self.publication(),
            tuple(self.matched_by()),
            tuple(self.bindings()),
            self.bindings_included(),
            self.bindings_truncated(),
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, GenericGlossaryTerm):
            return NotImplemented
        return self._snapshot_fields() == other._snapshot_fields()

    def __hash__(self) -> int:
        return hash(self._snapshot_fields())

    def name(self) -> str:
        return self._term.name()

    def definition(self) -> Optional[str]:
        return self._term.definition()

    def synonyms(self) -> list[str]:
        return self._term.synonyms()

    def status(self) -> GlossaryTerm.Status:
        return self._term.status()

    def domains(self) -> list[str]:
        return self._term.domains()

    def broader(self) -> list[str]:
        return self._term.broader()

    def narrower(self) -> list[str]:
        return self._term.narrower()

    def related(self) -> list[str]:
        return self._term.related()

    def contains(self) -> list[str]:
        return self._term.contains()

    def replaced_by(self) -> Optional[str]:
        return self._term.replaced_by()

    def links(self) -> list[TermLink]:
        return self._term.links()

    def owner(self) -> Optional[Owner]:
        return deepcopy(self._term.owner())

    def source_ref(self) -> Optional[str]:
        return self._term.source_ref()

    def properties(self) -> dict[str, str]:
        return self._term.properties()

    def version(self) -> int:
        return self._term.version()

    def revision_token(self) -> Optional[str]:
        return self._term.revision_token()

    def audit_info(self) -> Optional[Audit]:
        return deepcopy(self._term.audit_info())

    def publication(self) -> Optional[TermPublication]:
        return self._term.publication()

    def matched_by(self) -> list[TermMatch]:
        return self._term.matched_by()

    def bindings(self) -> list[TermBinding]:
        return self._term.bindings()

    def bindings_included(self) -> bool:
        return self._term.bindings_included()

    def bindings_truncated(self) -> bool:
        return self._term.bindings_truncated()
