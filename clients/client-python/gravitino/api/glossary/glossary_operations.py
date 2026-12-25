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

from abc import ABC, abstractmethod
from collections.abc import Sequence
from enum import Enum
from typing import Optional

from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_binding import TermBinding
from gravitino.api.metadata_object import MetadataObject
from gravitino.api.glossary.term_change import TermChangeVariant
from gravitino.api.glossary.term_spec import TermSpec


class GlossaryOperations(ABC):
    """Glossary term operations of a metalake.

    Terms the caller cannot see are omitted from lists, and loading one raises
    NoSuchTermException.
    """

    class RelationDirection(Enum):
        """Direction in which to read the direct relationships of a term."""

        BROADER = "BROADER"
        NARROWER = "NARROWER"
        RELATED = "RELATED"
        CONTAINS = "CONTAINS"
        CONTAINED_BY = "CONTAINED_BY"
        REPLACED_BY = "REPLACED_BY"
        REPLACES = "REPLACES"

    class HierarchyDirection(Enum):
        """Direction in which to walk a term hierarchy."""

        BROADER = "BROADER"
        NARROWER = "NARROWER"

    @abstractmethod
    def list_terms(self) -> list[str]:
        """List the names of visible terms."""
        raise NotImplementedError

    @abstractmethod
    def list_terms_info(self) -> list[GlossaryTerm]:
        """List visible term snapshots."""
        raise NotImplementedError

    @abstractmethod
    def get_term(
        self, name: str, status: Optional[GlossaryTerm.Status] = None
    ) -> GlossaryTerm:
        """Load a term by name, optionally requiring a lifecycle status."""
        raise NotImplementedError

    @abstractmethod
    def create_term(self, spec: TermSpec) -> GlossaryTerm:
        """Create a term and its initial relationships atomically."""
        raise NotImplementedError

    @abstractmethod
    def alter_term(
        self,
        name: str,
        *changes: TermChangeVariant,
        expected_revision: Optional[str] = None,
    ) -> GlossaryTerm:
        """Apply term changes atomically.

        When expected_revision is given, it must match the term's current
        revision token or TermVersionConflictException is raised.
        """
        raise NotImplementedError

    @abstractmethod
    def drop_term(self, name: str) -> bool:
        """Drop a term. Return False when it is missing or hidden."""
        raise NotImplementedError

    @abstractmethod
    def match_terms(
        self,
        words: Sequence[str],
        domain: Optional[str] = None,
        include_bindings: bool = False,
    ) -> list[GlossaryTerm]:
        """Look up at most 20 business words by term name or synonym."""
        raise NotImplementedError

    @abstractmethod
    def list_term_relations(
        self,
        name: str,
        direction: RelationDirection,
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[GlossaryTerm]:
        """List visible direct neighbours of a term in the requested direction."""
        raise NotImplementedError

    @abstractmethod
    def get_term_hierarchy(
        self,
        name: str,
        direction: HierarchyDirection = HierarchyDirection.NARROWER,
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[GlossaryTerm]:
        """Walk the hierarchy from a term, excluding the root itself."""
        raise NotImplementedError

    @abstractmethod
    def list_term_revisions(
        self,
        name: str,
        before_revision_id: Optional[int] = None,
        limit: int = 100,
    ) -> list[int]:
        """List visible revision IDs in descending order, newest first."""
        raise NotImplementedError

    @abstractmethod
    def get_term_revision(self, name: str, revision_id: int) -> GlossaryTerm:
        """Read an exact historical revision of a term."""
        raise NotImplementedError

    @abstractmethod
    def list_term_bindings(
        self,
        name: str,
        kind: Optional[TermBinding.Kind] = None,
        types: Optional[Sequence[MetadataObject.Type]] = None,
        status: Optional[GlossaryTerm.Status] = None,
    ) -> list[TermBinding]:
        """List visible objects and metrics bound to a term."""
        raise NotImplementedError
