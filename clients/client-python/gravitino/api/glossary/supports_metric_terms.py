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


class SupportsMetricTerms(ABC):
    """Glossary term bindings of a semantic model's metrics."""

    @abstractmethod
    def list_metric_terms(self, metric: str) -> list[str]:
        """List the names of terms bound to a metric."""
        raise NotImplementedError

    @abstractmethod
    def list_metric_terms_info(self, metric: str) -> list[GlossaryTerm]:
        """List snapshots of terms bound to a metric."""
        raise NotImplementedError

    @abstractmethod
    def associate_metric_terms(
        self,
        metric: str,
        terms_to_add: Sequence[str],
        terms_to_remove: Sequence[str],
    ) -> list[str]:
        """Add and remove metric term bindings, returning the resulting names."""
        raise NotImplementedError
