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

from abc import ABC, abstractmethod
from collections.abc import Sequence

from gravitino.api.glossary.glossary_term import GlossaryTerm


class SupportsTerms(ABC):
    """Glossary term bindings of a metadata object.

    This interface is declared with the term operations; the binding
    implementations on metadata objects follow in a separate change.
    """

    @abstractmethod
    def list_terms(self) -> list[str]:
        """List the names of terms bound to this object."""
        raise NotImplementedError

    @abstractmethod
    def list_terms_info(self) -> list[GlossaryTerm]:
        """List snapshots of terms bound to this object."""
        raise NotImplementedError

    @abstractmethod
    def associate_terms(
        self, terms_to_add: Sequence[str], terms_to_remove: Sequence[str]
    ) -> list[str]:
        """Add and remove term bindings, returning the resulting term names."""
        raise NotImplementedError

    def list_column_terms(self) -> dict[str, list[GlossaryTerm]]:
        """List term snapshots by column. Only tables support this."""
        raise NotImplementedError("Listing column terms is not supported")
