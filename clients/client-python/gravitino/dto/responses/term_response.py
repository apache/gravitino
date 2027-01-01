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

from gravitino.dto.glossary_dto import TermDTO
from gravitino.dto.responses.base_response import BaseResponse
from gravitino.exceptions.base import IllegalArgumentException
from gravitino.utils.precondition import Precondition


def _decode_term_names(value: object) -> Optional[list[str]]:
    if value is None:
        return None
    if not isinstance(value, list) or not all(isinstance(name, str) for name in value):
        raise IllegalArgumentException("names must be an array of strings")
    return value


def _decode_revisions(value: object) -> Optional[list[int]]:
    if value is None:
        return None
    if not isinstance(value, list) or not all(
        isinstance(revision, int) and not isinstance(revision, bool)
        for revision in value
    ):
        raise IllegalArgumentException("revisions must be an array of integers")
    return value


@dataclass_json
@dataclass
class TermNamesListResponse(BaseResponse):
    """Visible glossary term names."""

    _names: Optional[list[str]] = field(
        default=None, metadata=config(field_name="names", decoder=_decode_term_names)
    )

    def names(self) -> list[str]:
        return self._names

    def validate(self) -> None:
        super().validate()
        Precondition.check_argument(
            self._names is not None, "Term names must not be None"
        )
        for name in self._names:
            Precondition.check_argument(
                isinstance(name, str) and bool(name.strip()),
                "Term name must not be blank",
            )


@dataclass_json
@dataclass
class TermListResponse(BaseResponse):
    """Visible glossary term snapshots."""

    _terms: Optional[list[TermDTO]] = field(
        default=None, metadata=config(field_name="terms")
    )

    def terms(self) -> list[TermDTO]:
        return self._terms

    def validate(self) -> None:
        super().validate()
        Precondition.check_argument(self._terms is not None, "Terms must not be None")
        for term in self._terms:
            term.validate()


@dataclass_json
@dataclass
class TermTreeResponse(TermListResponse):
    """Terms reachable from a hierarchy root, excluding the root."""


@dataclass_json
@dataclass
class TermResponse(BaseResponse):
    """A glossary term snapshot response."""

    _term: Optional[TermDTO] = field(default=None, metadata=config(field_name="term"))

    def term(self) -> TermDTO:
        return self._term

    def validate(self) -> None:
        super().validate()
        Precondition.check_argument(
            self._term is not None, "Term response must have a term"
        )
        self._term.validate()


@dataclass_json
@dataclass
class TermRevisionListResponse(BaseResponse):
    """Visible glossary term revision IDs, newest first."""

    _revisions: Optional[list[int]] = field(
        default=None,
        metadata=config(field_name="revisions", decoder=_decode_revisions),
    )

    def revisions(self) -> list[int]:
        return self._revisions

    def validate(self) -> None:
        super().validate()
        Precondition.check_argument(
            self._revisions is not None, "Revisions must not be None"
        )
        for revision in self._revisions:
            Precondition.check_argument(
                isinstance(revision, int)
                and not isinstance(revision, bool)
                and revision > 0,
                "Revision IDs must be positive integers",
            )
