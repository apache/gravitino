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

from abc import ABC
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Optional

from dataclasses_json import config

from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_link import TermLink


class TermChange(ABC):
    """A single edit in an atomic glossary term update."""

    @staticmethod
    def rename(new_name: str) -> TermChange.Rename:
        """Rename the term."""
        return TermChange.Rename(new_name)

    @staticmethod
    def update_definition(new_definition: Optional[str]) -> TermChange.UpdateDefinition:
        """Update or clear the definition."""
        return TermChange.UpdateDefinition(new_definition)

    @staticmethod
    def set_status(status: GlossaryTerm.Status) -> TermChange.SetStatus:
        """Set the lifecycle status."""
        return TermChange.SetStatus(status)

    @staticmethod
    def add_synonym(synonym: str) -> TermChange.AddSynonym:
        """Add a synonym."""
        return TermChange.AddSynonym(synonym)

    @staticmethod
    def remove_synonym(synonym: str) -> TermChange.RemoveSynonym:
        """Remove a synonym."""
        return TermChange.RemoveSynonym(synonym)

    @staticmethod
    def add_domain(domain: str) -> TermChange.AddDomain:
        """Add a governing domain."""
        return TermChange.AddDomain(domain)

    @staticmethod
    def remove_domain(domain: str) -> TermChange.RemoveDomain:
        """Remove a governing domain."""
        return TermChange.RemoveDomain(domain)

    @staticmethod
    def add_broader(broader: str) -> TermChange.AddBroader:
        """Add a broader term."""
        return TermChange.AddBroader(broader)

    @staticmethod
    def remove_broader(broader: str) -> TermChange.RemoveBroader:
        """Remove a broader term."""
        return TermChange.RemoveBroader(broader)

    @staticmethod
    def add_related(related: str) -> TermChange.AddRelated:
        """Add a related term."""
        return TermChange.AddRelated(related)

    @staticmethod
    def remove_related(related: str) -> TermChange.RemoveRelated:
        """Remove a related term."""
        return TermChange.RemoveRelated(related)

    @staticmethod
    def add_contains(contained: str) -> TermChange.AddContains:
        """Add a contained term."""
        return TermChange.AddContains(contained)

    @staticmethod
    def remove_contains(contained: str) -> TermChange.RemoveContains:
        """Remove a contained term."""
        return TermChange.RemoveContains(contained)

    @staticmethod
    def set_replacement(replacement: str) -> TermChange.SetReplacement:
        """Designate a successor term."""
        return TermChange.SetReplacement(replacement)

    @staticmethod
    def clear_replacement(replacement: str) -> TermChange.ClearReplacement:
        """Clear the designated successor term."""
        return TermChange.ClearReplacement(replacement)

    @staticmethod
    def set_source_ref(source_ref: Optional[str]) -> TermChange.SetSourceRef:
        """Update or clear the source reference."""
        return TermChange.SetSourceRef(source_ref)

    @staticmethod
    def remove_property(property_name: str) -> TermChange.RemoveProperty:
        """Remove a property."""
        return TermChange.RemoveProperty(property_name)

    @staticmethod
    def update_links(links: Sequence[TermLink]) -> TermChange.UpdateLinks:
        """Replace the external links."""
        return TermChange.UpdateLinks(tuple(links))

    @staticmethod
    def set_property(property_name: str, value: str) -> TermChange.SetProperty:
        """Set a property value."""
        return TermChange.SetProperty(property_name, value)

    @dataclass(frozen=True, eq=True)
    class Rename:
        """Rename the term."""

        _new_name: str = field(metadata=config(field_name="newName"))

        @property
        def new_name(self) -> str:
            """Return the change value."""
            return self._new_name

        def __str__(self) -> str:
            return f"RENAME {self._new_name}"

    @dataclass(frozen=True, eq=True)
    class UpdateDefinition:
        """Update or clear the definition."""

        _new_definition: Optional[str] = field(
            metadata=config(field_name="newDefinition")
        )

        @property
        def new_definition(self) -> Optional[str]:
            """Return the change value."""
            return self._new_definition

        def __str__(self) -> str:
            return f"UPDATEDEFINITION {self._new_definition}"

    @dataclass(frozen=True, eq=True)
    class SetStatus:
        """Set the lifecycle status."""

        _status: GlossaryTerm.Status = field(metadata=config(field_name="status"))

        @property
        def status(self) -> GlossaryTerm.Status:
            """Return the change value."""
            return self._status

        def __str__(self) -> str:
            return f"SETSTATUS {self._status}"

    @dataclass(frozen=True, eq=True)
    class AddSynonym:
        """Add a synonym."""

        _synonym: str = field(metadata=config(field_name="synonym"))

        @property
        def synonym(self) -> str:
            """Return the change value."""
            return self._synonym

        def __str__(self) -> str:
            return f"ADDSYNONYM {self._synonym}"

    @dataclass(frozen=True, eq=True)
    class RemoveSynonym:
        """Remove a synonym."""

        _synonym: str = field(metadata=config(field_name="synonym"))

        @property
        def synonym(self) -> str:
            """Return the change value."""
            return self._synonym

        def __str__(self) -> str:
            return f"REMOVESYNONYM {self._synonym}"

    @dataclass(frozen=True, eq=True)
    class AddDomain:
        """Add a governing domain."""

        _domain: str = field(metadata=config(field_name="domain"))

        @property
        def domain(self) -> str:
            """Return the change value."""
            return self._domain

        def __str__(self) -> str:
            return f"ADDDOMAIN {self._domain}"

    @dataclass(frozen=True, eq=True)
    class RemoveDomain:
        """Remove a governing domain."""

        _domain: str = field(metadata=config(field_name="domain"))

        @property
        def domain(self) -> str:
            """Return the change value."""
            return self._domain

        def __str__(self) -> str:
            return f"REMOVEDOMAIN {self._domain}"

    @dataclass(frozen=True, eq=True)
    class AddBroader:
        """Add a broader term."""

        _broader: str = field(metadata=config(field_name="broader"))

        @property
        def broader(self) -> str:
            """Return the change value."""
            return self._broader

        def __str__(self) -> str:
            return f"ADDBROADER {self._broader}"

    @dataclass(frozen=True, eq=True)
    class RemoveBroader:
        """Remove a broader term."""

        _broader: str = field(metadata=config(field_name="broader"))

        @property
        def broader(self) -> str:
            """Return the change value."""
            return self._broader

        def __str__(self) -> str:
            return f"REMOVEBROADER {self._broader}"

    @dataclass(frozen=True, eq=True)
    class AddRelated:
        """Add a related term."""

        _related: str = field(metadata=config(field_name="related"))

        @property
        def related(self) -> str:
            """Return the change value."""
            return self._related

        def __str__(self) -> str:
            return f"ADDRELATED {self._related}"

    @dataclass(frozen=True, eq=True)
    class RemoveRelated:
        """Remove a related term."""

        _related: str = field(metadata=config(field_name="related"))

        @property
        def related(self) -> str:
            """Return the change value."""
            return self._related

        def __str__(self) -> str:
            return f"REMOVERELATED {self._related}"

    @dataclass(frozen=True, eq=True)
    class AddContains:
        """Add a contained term."""

        _contained: str = field(metadata=config(field_name="contained"))

        @property
        def contained(self) -> str:
            """Return the change value."""
            return self._contained

        def __str__(self) -> str:
            return f"ADDCONTAINS {self._contained}"

    @dataclass(frozen=True, eq=True)
    class RemoveContains:
        """Remove a contained term."""

        _contained: str = field(metadata=config(field_name="contained"))

        @property
        def contained(self) -> str:
            """Return the change value."""
            return self._contained

        def __str__(self) -> str:
            return f"REMOVECONTAINS {self._contained}"

    @dataclass(frozen=True, eq=True)
    class SetReplacement:
        """Designate a successor term."""

        _replacement: str = field(metadata=config(field_name="replacement"))

        @property
        def replacement(self) -> str:
            """Return the change value."""
            return self._replacement

        def __str__(self) -> str:
            return f"SETREPLACEMENT {self._replacement}"

    @dataclass(frozen=True, eq=True)
    class ClearReplacement:
        """Clear the designated successor term."""

        _replacement: str = field(metadata=config(field_name="replacement"))

        @property
        def replacement(self) -> str:
            """Return the change value."""
            return self._replacement

        def __str__(self) -> str:
            return f"CLEARREPLACEMENT {self._replacement}"

    @dataclass(frozen=True, eq=True)
    class SetSourceRef:
        """Update or clear the source reference."""

        _source_ref: Optional[str] = field(metadata=config(field_name="sourceRef"))

        @property
        def source_ref(self) -> Optional[str]:
            """Return the change value."""
            return self._source_ref

        def __str__(self) -> str:
            return f"SETSOURCEREF {self._source_ref}"

    @dataclass(frozen=True, eq=True)
    class RemoveProperty:
        """Remove a property."""

        _property_name: str = field(metadata=config(field_name="property"))

        @property
        def property_name(self) -> str:
            """Return the change value."""
            return self._property_name

        def __str__(self) -> str:
            return f"REMOVEPROPERTY {self._property_name}"

    @dataclass(frozen=True, eq=True)
    class UpdateLinks:
        """Replace the external links."""

        _links: tuple[TermLink, ...] = field(metadata=config(field_name="links"))

        @property
        def links(self) -> tuple[TermLink, ...]:
            """Return the replacement links."""
            return self._links

        def __str__(self) -> str:
            return f"UPDATELINKS {self._links}"

    @dataclass(frozen=True, eq=True)
    class SetProperty:
        """Set a property value."""

        _property_name: str = field(metadata=config(field_name="property"))
        _value: str = field(metadata=config(field_name="value"))

        @property
        def property_name(self) -> str:
            """Return the property to set."""
            return self._property_name

        @property
        def value(self) -> str:
            """Return the property value."""
            return self._value

        def __str__(self) -> str:
            return f"SETPROPERTY {self._property_name} = {self._value}"


TermChangeVariant = (
    TermChange.Rename
    | TermChange.UpdateDefinition
    | TermChange.SetStatus
    | TermChange.AddSynonym
    | TermChange.RemoveSynonym
    | TermChange.AddDomain
    | TermChange.RemoveDomain
    | TermChange.AddBroader
    | TermChange.RemoveBroader
    | TermChange.AddRelated
    | TermChange.RemoveRelated
    | TermChange.AddContains
    | TermChange.RemoveContains
    | TermChange.SetReplacement
    | TermChange.ClearReplacement
    | TermChange.SetSourceRef
    | TermChange.RemoveProperty
    | TermChange.UpdateLinks
    | TermChange.SetProperty
)
