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


from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Optional

from dataclasses_json import config, dataclass_json

from gravitino.rest.rest_message import RESTRequest
from gravitino.utils.precondition import Precondition


@dataclass_json
@dataclass
class TermsAssociateRequest(RESTRequest):
    """Atomically add and remove glossary term bindings."""

    _terms_to_add: Optional[list[str]] = field(
        default=None, metadata=config(field_name="termsToAdd")
    )
    _terms_to_remove: Optional[list[str]] = field(
        default=None, metadata=config(field_name="termsToRemove")
    )

    @staticmethod
    def of(
        terms_to_add: Optional[Sequence[str]],
        terms_to_remove: Optional[Sequence[str]],
    ) -> "TermsAssociateRequest":
        for values, field_name in (
            (terms_to_add, "termsToAdd"),
            (terms_to_remove, "termsToRemove"),
        ):
            Precondition.check_argument(
                values is None
                or (
                    isinstance(values, Sequence)
                    and not isinstance(values, (str, bytes))
                ),
                f"{field_name} must be a sequence of term names",
            )
        return TermsAssociateRequest(
            list(terms_to_add) if terms_to_add is not None else None,
            list(terms_to_remove) if terms_to_remove is not None else None,
        )

    def validate(self) -> None:
        Precondition.check_argument(
            self._terms_to_add is not None or self._terms_to_remove is not None,
            "termsToAdd and termsToRemove cannot both be null",
        )
        for values, field_name in (
            (self._terms_to_add, "termsToAdd"),
            (self._terms_to_remove, "termsToRemove"),
        ):
            if values is not None:
                Precondition.check_argument(
                    all(
                        isinstance(value, str) and bool(value.strip())
                        for value in values
                    ),
                    f"{field_name} must not contain null or empty term names",
                )
