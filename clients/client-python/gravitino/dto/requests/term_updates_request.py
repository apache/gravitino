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

    @staticmethod
    def from_changes(
        changes: tuple[TermChangeVariant, ...],
        expected_revision: Optional[str] = None,
    ) -> "TermUpdatesRequest":
        """Build an updates request from API term changes."""
        updates: list[TermUpdateRequestBase] = []
        for change in changes:
            if isinstance(change, TermChange.Rename):
                updates.append(TermUpdateRequest.RenameTermRequest(change.new_name))
            elif isinstance(change, TermChange.UpdateDefinition):
                updates.append(
                    TermUpdateRequest.UpdateDefinitionRequest(change.new_definition)
                )
            elif isinstance(change, TermChange.SetStatus):
                updates.append(TermUpdateRequest.SetStatusRequest(change.status))
            elif isinstance(change, TermChange.AddSynonym):
                updates.append(TermUpdateRequest.AddSynonymRequest(change.synonym))
            elif isinstance(change, TermChange.RemoveSynonym):
                updates.append(TermUpdateRequest.RemoveSynonymRequest(change.synonym))
            elif isinstance(change, TermChange.AddDomain):
                updates.append(TermUpdateRequest.AddDomainRequest(change.domain))
            elif isinstance(change, TermChange.RemoveDomain):
                updates.append(TermUpdateRequest.RemoveDomainRequest(change.domain))
            elif isinstance(change, TermChange.AddBroader):
                updates.append(TermUpdateRequest.AddBroaderRequest(change.broader))
            elif isinstance(change, TermChange.RemoveBroader):
                updates.append(TermUpdateRequest.RemoveBroaderRequest(change.broader))
            elif isinstance(change, TermChange.AddRelated):
                updates.append(TermUpdateRequest.AddRelatedRequest(change.related))
            elif isinstance(change, TermChange.RemoveRelated):
                updates.append(TermUpdateRequest.RemoveRelatedRequest(change.related))
            elif isinstance(change, TermChange.AddContains):
                updates.append(TermUpdateRequest.AddContainsRequest(change.contained))
            elif isinstance(change, TermChange.RemoveContains):
                updates.append(
                    TermUpdateRequest.RemoveContainsRequest(change.contained)
                )
            elif isinstance(change, TermChange.SetReplacement):
                updates.append(
                    TermUpdateRequest.SetReplacementRequest(change.replacement)
                )
            elif isinstance(change, TermChange.ClearReplacement):
                updates.append(
                    TermUpdateRequest.ClearReplacementRequest(change.replacement)
                )
            elif isinstance(change, TermChange.UpdateLinks):
                updates.append(
                    TermUpdateRequest.UpdateLinksRequest(
                        [TermLinkDTO(link.url, link.label) for link in change.links]
                    )
                )
            elif isinstance(change, TermChange.SetSourceRef):
                updates.append(TermUpdateRequest.SetSourceRefRequest(change.source_ref))
            elif isinstance(change, TermChange.SetProperty):
                updates.append(
                    TermUpdateRequest.SetPropertyRequest(
                        change.property_name, change.value
                    )
                )
            elif isinstance(change, TermChange.RemoveProperty):
                updates.append(
                    TermUpdateRequest.RemovePropertyRequest(change.property_name)
                )
            else:
                raise IllegalArgumentException(
                    f"Unsupported term change: {type(change).__name__}"
                )
        return TermUpdatesRequest(updates, expected_revision)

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
