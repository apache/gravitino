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
from typing import ClassVar, Optional

from gravitino.api.metadata_object import MetadataObject
from gravitino.utils.precondition import Precondition


@dataclass(frozen=True)
class TermBinding:
    """A binding between a glossary term and a metadata object or metric."""

    class Kind(Enum):
        """How a bound object relates to the term."""

        IMPLEMENTED_BY = "IMPLEMENTED_BY"
        USED_BY = "USED_BY"

    IMPLEMENTED_BY_TYPES: ClassVar[frozenset] = frozenset(
        {
            MetadataObject.Type.CATALOG,
            MetadataObject.Type.SCHEMA,
            MetadataObject.Type.TABLE,
            MetadataObject.Type.VIEW,
            MetadataObject.Type.COLUMN,
            MetadataObject.Type.FILESET,
            MetadataObject.Type.TOPIC,
            MetadataObject.Type.MODEL,
            MetadataObject.Type.SEMANTIC_MODEL,
        }
    )

    _kind: Kind
    _object: MetadataObject
    _metric: Optional[str] = None

    def __post_init__(self) -> None:
        Precondition.check_argument(
            isinstance(self._kind, TermBinding.Kind), "kind must be a TermBinding.Kind"
        )
        Precondition.check_argument(
            isinstance(self._object, MetadataObject), "object must be a MetadataObject"
        )
        if self._kind is TermBinding.Kind.IMPLEMENTED_BY:
            Precondition.check_argument(
                self._object.type() in TermBinding.IMPLEMENTED_BY_TYPES,
                f"A term cannot be implemented by an object of type "
                f"{self._object.type()}",
            )
            Precondition.check_argument(
                self._metric is None, "An implemented-by binding has no metric"
            )
        else:
            Precondition.check_argument(
                self._object.type() is MetadataObject.Type.SEMANTIC_MODEL,
                "A term can be used only by a metric of a semantic model",
            )
            Precondition.check_argument(
                isinstance(self._metric, str) and bool(self._metric.strip()),
                "Metric name cannot be blank",
            )

    @staticmethod
    def implemented_by(metadata_object: MetadataObject) -> "TermBinding":
        """Bind a term to the object that implements it."""
        return TermBinding(TermBinding.Kind.IMPLEMENTED_BY, metadata_object)

    @staticmethod
    def used_by(semantic_model: MetadataObject, metric: str) -> "TermBinding":
        """Bind a term to a semantic-model metric that uses it."""
        return TermBinding(TermBinding.Kind.USED_BY, semantic_model, metric)

    def kind(self) -> Kind:
        """Return how the bound object relates to the term."""
        return self._kind

    def metadata_object(self) -> MetadataObject:
        """Return the bound metadata object."""
        return self._object

    def metric(self) -> Optional[str]:
        """Return the bound metric name for used-by bindings, else None."""
        return self._metric

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TermBinding):
            return NotImplemented
        return (
            self._kind is other._kind
            and self._metric == other._metric
            and self._object.type() is other._object.type()
            and self._object.parent() == other._object.parent()
            and self._object.name() == other._object.name()
        )

    def __hash__(self) -> int:
        return hash(
            (
                self._kind,
                self._object.type(),
                self._object.parent(),
                self._object.name(),
                self._metric,
            )
        )
