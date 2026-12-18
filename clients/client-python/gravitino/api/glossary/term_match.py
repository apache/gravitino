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

from dataclasses import dataclass
from enum import Enum

from gravitino.utils.precondition import Precondition


@dataclass(frozen=True)
class TermMatch:
    """Why a lookup word matched a glossary term."""

    class Field(Enum):
        """The term field that matched a lookup word."""

        NAME = "NAME"
        SYNONYM = "SYNONYM"

    word: str
    field: Field

    def __post_init__(self) -> None:
        Precondition.check_argument(
            isinstance(self.word, str) and bool(self.word.strip()),
            "word must not be blank",
        )
        Precondition.check_argument(
            isinstance(self.field, TermMatch.Field), "field must be a TermMatch.Field"
        )

    @staticmethod
    def of(word: str, field: Field) -> "TermMatch":
        """Create a term match."""
        return TermMatch(word, field)
