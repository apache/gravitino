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

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Optional

from gravitino.api.glossary.glossary_term import GlossaryTerm
from gravitino.api.glossary.term_link import TermLink
from gravitino.utils.precondition import Precondition


def _names(values: Sequence[str], field_name: str) -> tuple[str, ...]:
    Precondition.check_argument(
        isinstance(values, Sequence)
        and not isinstance(values, (str, bytes))
        and all(isinstance(value, str) and bool(value.strip()) for value in values),
        f"{field_name} must be a sequence of non-blank names",
    )
    return tuple(values)


@dataclass(frozen=True)
class TermSpec:  # pylint: disable=too-many-instance-attributes
    """The definition of a glossary term to create. Only the name is required.

    Omitted collections and properties start empty. When status is omitted, the
    server publication policy decides the outcome.
    """

    name: str
    definition: Optional[str] = None
    synonyms: Sequence[str] = ()
    status: Optional[GlossaryTerm.Status] = None
    domains: Sequence[str] = ()
    broader: Sequence[str] = ()
    related: Sequence[str] = ()
    contains: Sequence[str] = ()
    links: Sequence[TermLink] = ()
    source_ref: Optional[str] = None
    properties: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        Precondition.check_argument(
            isinstance(self.name, str) and bool(self.name.strip()),
            "name must not be blank",
        )
        Precondition.check_argument(
            self.definition is None or isinstance(self.definition, str),
            "definition must be a string or None",
        )
        Precondition.check_argument(
            self.status is None or isinstance(self.status, GlossaryTerm.Status),
            "status must be a GlossaryTerm.Status or None",
        )
        Precondition.check_argument(
            self.source_ref is None or isinstance(self.source_ref, str),
            "source_ref must be a string or None",
        )
        for field_name in ("synonyms", "domains", "broader", "related", "contains"):
            object.__setattr__(
                self, field_name, _names(getattr(self, field_name), field_name)
            )
        Precondition.check_argument(
            isinstance(self.links, Sequence)
            and not isinstance(self.links, (str, bytes))
            and all(isinstance(link, TermLink) for link in self.links),
            "links must be a sequence of TermLink",
        )
        object.__setattr__(self, "links", tuple(self.links))
        Precondition.check_argument(
            isinstance(self.properties, Mapping)
            and all(
                isinstance(key, str) and isinstance(value, str)
                for key, value in self.properties.items()
            ),
            "properties must map strings to strings",
        )
        object.__setattr__(self, "properties", dict(self.properties))
