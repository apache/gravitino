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
class TagValue:
    """A tag name and optional exact value. None matches any assignment."""

    _name: str
    _value: Optional[str] = None

    def __post_init__(self) -> None:
        Precondition.check_argument(
            isinstance(self._name, str) and bool(self._name.strip()),
            "Tag name must not be blank",
        )
        if self._value is not None:
            self.validate_value(self._value)

    @staticmethod
    def validate_value(value: str) -> None:
        """Validate an exact, non-null value without normalizing it.

        Raises:
            ValueError: If the value is blank, padded with whitespace, or longer
                than 256 UTF-16 code units.
        """
        Precondition.check_argument(
            isinstance(value, str)
            and bool(value.strip())
            and value == value.strip()
            # Java String.length() counts UTF-16 code units.
            and len(value.encode("utf-16-le", errors="surrogatepass")) // 2 <= 256,
            "Tag value must contain 1 to 256 UTF-16 code units with no leading or trailing whitespace",
        )

    def name(self) -> str:
        """Return the tag name."""
        return self._name

    def value(self) -> Optional[str]:
        """Return the exact value, or None to match any assignment."""
        return self._value
