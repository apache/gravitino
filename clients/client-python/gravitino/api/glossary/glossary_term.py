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

from abc import abstractmethod
from enum import Enum
from typing import Optional

from gravitino.api.audit import Audit
from gravitino.api.auditable import Auditable
from gravitino.api.authorization.owner import Owner
from gravitino.api.glossary.term_binding import TermBinding
from gravitino.api.glossary.term_link import TermLink
from gravitino.api.glossary.term_match import TermMatch
from gravitino.api.glossary.term_publication import TermPublication


class GlossaryTerm(Auditable):
    """A business glossary term snapshot.

    A term the caller cannot see, such as another user's draft, is omitted from
    lists and raises NoSuchTermException when loaded directly.
    """

    class Status(Enum):
        """Lifecycle status of a glossary term."""

        DRAFT = "DRAFT"
        APPROVED = "APPROVED"
        DEPRECATED = "DEPRECATED"

    @abstractmethod
    def name(self) -> str:
        """Return the term name."""
        raise NotImplementedError

    @abstractmethod
    def definition(self) -> Optional[str]:
        """Return the definition, or None when it is not set."""
        raise NotImplementedError

    @abstractmethod
    def synonyms(self) -> list[str]:
        """Return a copy of the synonyms."""
        raise NotImplementedError

    @abstractmethod
    def status(self) -> GlossaryTerm.Status:
        """Return the lifecycle status."""
        raise NotImplementedError

    @abstractmethod
    def domains(self) -> list[str]:
        """Return a copy of the governing domain names."""
        raise NotImplementedError

    @abstractmethod
    def broader(self) -> list[str]:
        """Return a copy of the broader term names."""
        raise NotImplementedError

    @abstractmethod
    def narrower(self) -> list[str]:
        """Return a copy of the narrower term names."""
        raise NotImplementedError

    @abstractmethod
    def related(self) -> list[str]:
        """Return a copy of the related term names."""
        raise NotImplementedError

    @abstractmethod
    def contains(self) -> list[str]:
        """Return a copy of the contained term names."""
        raise NotImplementedError

    @abstractmethod
    def replaced_by(self) -> Optional[str]:
        """Return the designated successor name, if any."""
        raise NotImplementedError

    @abstractmethod
    def links(self) -> list[TermLink]:
        """Return a copy of the external links."""
        raise NotImplementedError

    @abstractmethod
    def owner(self) -> Optional[Owner]:
        """Return the owner, when the snapshot carries one."""
        raise NotImplementedError

    @abstractmethod
    def source_ref(self) -> Optional[str]:
        """Return the external source reference, if any."""
        raise NotImplementedError

    @abstractmethod
    def properties(self) -> dict[str, str]:
        """Return a copy of the properties."""
        raise NotImplementedError

    @abstractmethod
    def version(self) -> int:
        """Return the concurrency version."""
        raise NotImplementedError

    @abstractmethod
    def revision_token(self) -> Optional[str]:
        """Return the opaque token for optimistic-locking updates."""
        raise NotImplementedError

    @abstractmethod
    def audit_info(self) -> Optional[Audit]:
        """Return the audit information, when the snapshot carries it."""
        raise NotImplementedError

    @abstractmethod
    def publication(self) -> Optional[TermPublication]:
        """Return publication metadata for a write or historical read, if present."""
        raise NotImplementedError

    @abstractmethod
    def matched_by(self) -> list[TermMatch]:
        """Return why lookup words matched this term."""
        raise NotImplementedError

    @abstractmethod
    def bindings(self) -> list[TermBinding]:
        """Return the binding preview, empty when bindings were not included."""
        raise NotImplementedError

    @abstractmethod
    def bindings_included(self) -> bool:
        """Return whether the snapshot carries a binding preview."""
        raise NotImplementedError

    @abstractmethod
    def bindings_truncated(self) -> bool:
        """Return whether an included binding preview was truncated."""
        raise NotImplementedError
