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
from typing import Optional

from gravitino.utils.precondition import Precondition


@dataclass(frozen=True)
class TermPublication:
    """The business revision returned by a write and its publication pointers."""

    class State(Enum):
        """Lifecycle state of a term revision."""

        PUBLISHED = "PUBLISHED"
        DRAFT = "DRAFT"
        SUBMITTED = "SUBMITTED"
        REJECTED = "REJECTED"
        SUPERSEDED = "SUPERSEDED"

    term_id: int
    revision_id: int
    state: State
    published_revision_id: Optional[int] = None
    candidate_revision_id: Optional[int] = None

    def __post_init__(self) -> None:
        for value, name in (
            (self.term_id, "term_id"),
            (self.revision_id, "revision_id"),
            (self.published_revision_id, "published_revision_id"),
            (self.candidate_revision_id, "candidate_revision_id"),
        ):
            Precondition.check_argument(
                value is None
                or (
                    isinstance(value, int) and not isinstance(value, bool) and value > 0
                ),
                f"{name} must be a positive integer",
            )
        Precondition.check_argument(
            self.term_id is not None and self.revision_id is not None,
            "term_id and revision_id must not be None",
        )
        Precondition.check_argument(
            isinstance(self.state, TermPublication.State),
            "state must be a TermPublication.State",
        )
