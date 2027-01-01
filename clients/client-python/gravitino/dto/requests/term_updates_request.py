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

from gravitino.api.glossary.term_change import TermChange, TermChangeVariant
from gravitino.dto.glossary_dto import TermLinkDTO
from gravitino.dto.requests.term_update_request import (
    TermUpdateRequest,
    TermUpdateRequestBase,
)
from gravitino.exceptions.base import IllegalArgumentException
from gravitino.rest.rest_message import RESTRequest
from gravitino.utils.precondition import Precondition


@dataclass_json
@dataclass
class TermUpdatesRequest(RESTRequest):
    """A sequence of glossary term changes applied atomically."""

    _updates: list[TermUpdateRequestBase] = field(metadata=config(field_name="updates"))
    # The server rejects an explicit null expectedRevision; omit it when unset.
    _expected_revision: Optional[str] = field(
        default=None,
        metadata=config(
            field_name="expectedRevision", exclude=lambda value: value is None
        ),
    )

    # Single-argument changes: change type -> (request type, attribute).
    _SIMPLE_UPDATES = {
        TermChange.Rename: (TermUpdateRequest.RenameTermRequest, "new_name"),
        TermChange.UpdateDefinition: (
            TermUpdateRequest.UpdateDefinitionRequest,
            "new_definition",
        ),
        TermChange.SetStatus: (TermUpdateRequest.SetStatusRequest, "status"),
        TermChange.AddSynonym: (TermUpdateRequest.AddSynonymRequest, "synonym"),
        TermChange.RemoveSynonym: (
            TermUpdateRequest.RemoveSynonymRequest,
            "synonym",
        ),
        TermChange.AddDomain: (TermUpdateRequest.AddDomainRequest, "domain"),
        TermChange.RemoveDomain: (TermUpdateRequest.RemoveDomainRequest, "domain"),
        TermChange.AddBroader: (TermUpdateRequest.AddBroaderRequest, "broader"),
        TermChange.RemoveBroader: (
            TermUpdateRequest.RemoveBroaderRequest,
            "broader",
        ),
        TermChange.AddRelated: (TermUpdateRequest.AddRelatedRequest, "related"),
        TermChange.RemoveRelated: (
            TermUpdateRequest.RemoveRelatedRequest,
            "related",
        ),
        TermChange.AddContains: (TermUpdateRequest.AddContainsRequest, "contained"),
        TermChange.RemoveContains: (
            TermUpdateRequest.RemoveContainsRequest,
            "contained",
        ),
        TermChange.SetReplacement: (
            TermUpdateRequest.SetReplacementRequest,
            "replacement",
        ),
        TermChange.ClearReplacement: (
            TermUpdateRequest.ClearReplacementRequest,
            "replacement",
        ),
        TermChange.SetSourceRef: (
            TermUpdateRequest.SetSourceRefRequest,
            "source_ref",
        ),
        TermChange.RemoveProperty: (
            TermUpdateRequest.RemovePropertyRequest,
            "property_name",
        ),
    }

    @staticmethod
    def _to_update(change: TermChangeVariant) -> TermUpdateRequestBase:
        simple = TermUpdatesRequest._SIMPLE_UPDATES.get(type(change))
        if simple is not None:
            request_type, attribute = simple
            return request_type(getattr(change, attribute))
        if isinstance(change, TermChange.UpdateLinks):
            return TermUpdateRequest.UpdateLinksRequest(
                [TermLinkDTO(link.url, link.label) for link in change.links]
            )
        if isinstance(change, TermChange.SetProperty):
            return TermUpdateRequest.SetPropertyRequest(
                change.property_name, change.value
            )
        raise IllegalArgumentException(
            f"Unsupported term change: {type(change).__name__}"
        )

    @staticmethod
    def from_changes(
        changes: tuple[TermChangeVariant, ...],
        expected_revision: Optional[str] = None,
    ) -> "TermUpdatesRequest":
        """Build an updates request from API term changes."""
        return TermUpdatesRequest(
            [TermUpdatesRequest._to_update(change) for change in changes],
            expected_revision,
        )

    def validate(self) -> None:
        Precondition.check_argument(
            self._expected_revision is None
            or (
                isinstance(self._expected_revision, str)
                and bool(self._expected_revision.strip())
            ),
            "expected_revision must not be blank",
        )
        Precondition.check_argument(
            isinstance(self._updates, list), "updates must be an array"
        )
        Precondition.check_argument(
            len(self._updates) > 0,
            "updates must contain one or more changes",
        )
        for update in self._updates:
            Precondition.check_argument(
                update is not None, "updates must not contain None"
            )
            update.validate()
