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
from typing import Optional

from gravitino.utils.precondition import Precondition


@dataclass(frozen=True)
class TermLink:
    """An external reference attached to a glossary term."""

    label: Optional[str]
    url: str

    def __post_init__(self) -> None:
        Precondition.check_argument(
            self.label is None or isinstance(self.label, str),
            "label must be a string or None",
        )
        Precondition.check_argument(
            isinstance(self.url, str) and bool(self.url.strip()),
            "url must not be blank",
        )

    @staticmethod
    def of(label: Optional[str], url: str) -> "TermLink":
        """Create a term link."""
        return TermLink(label, url)
