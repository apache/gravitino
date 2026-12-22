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
from typing import Optional

from gravitino.api.semantic.semantic_model import SemanticModel
from gravitino.api.semantic.semantic_model_change import SemanticModelChange
from gravitino.api.semantic.semantic_model_definition import SemanticModelDefinition
from gravitino.api.semantic.semantic_model_metric import SemanticModelMetric
from gravitino.api.semantic.semantic_model_revision import SemanticModelRevision
from gravitino.exceptions.base import (
    NoSuchSemanticModelException,
    UnsupportedOperationException,
)
from gravitino.name_identifier import NameIdentifier
from gravitino.namespace import Namespace


class SemanticModelCatalog(ABC):
    """The `SemanticModelCatalog` interface defines the public API for managing
    Semantic Models in a schema.

    Semantic Models are always managed by Gravitino, so this support does not
    depend on whether the underlying connector implements a semantic-model
    capability.
    """

    LATEST_REVISION = "latest"

    @abstractmethod
    def list_semantic_models(self, namespace: Namespace) -> list[NameIdentifier]:
        """List the Semantic Models in a namespace from the catalog.

        Identifiers rather than complete definitions are returned, so listing a
        schema does not transfer every model body.

        Args:
            namespace (Namespace): A schema namespace.

        Returns:
            list[NameIdentifier]: The Semantic Model identifiers in the namespace.

        Raises:
            NoSuchSchemaException: If the schema does not exist.
        """

    def list_metrics(self, namespace: Namespace) -> list[NameIdentifier]:
        """List visible metric identifiers across the Semantic Models in a schema.

        Identifiers are relative to this catalog. Each identifier's namespace
        contains the schema and Semantic Model names, and its name is the exact
        metric name.
        Results are ordered by model identifier and then case-sensitive metric name.

        Args:
            namespace (Namespace): A single-level schema namespace.

        Returns:
            list[NameIdentifier]: The visible metric identifiers, or an empty list.

        Raises:
            NoSuchSchemaException: If the schema does not exist.
            UnsupportedOperationException: If metric discovery is not supported.
        """
        raise UnsupportedOperationException("Metric listing is not supported")

    def list_metric_infos(self, namespace: Namespace) -> list[SemanticModelMetric]:
        """List complete visible metrics across the Semantic Models in a schema.

        Each result contains a namespace of schema and model names and the complete
        metric definition. Visibility and ordering match :meth:`list_metrics`.
        The request fails as a whole if metric definitions cannot be decoded.

        Args:
            namespace (Namespace): A single-level schema namespace.

        Returns:
            list[SemanticModelMetric]: The visible metrics, or an empty list.

        Raises:
            NoSuchSchemaException: If the schema does not exist.
            UnsupportedOperationException: If metric discovery is not supported.
        """
        raise UnsupportedOperationException("Metric info listing is not supported")

    @abstractmethod
    def load_semantic_model(
        self, identifier: NameIdentifier, revision: Optional[int | str] = None
    ) -> SemanticModel:
        """Load the active revision, a positive revision number, or "latest".

        Args:
            identifier (NameIdentifier): A Semantic Model identifier.
            revision: A positive revision number or "latest"; None selects active.

        Returns:
            SemanticModel: The Semantic Model metadata.

        Raises:
            NoSuchSemanticModelException: If the Semantic Model does not exist.
        """

    def list_semantic_model_revisions(
        self, identifier: NameIdentifier
    ) -> list[SemanticModelRevision]:
        """List visible, retained revision summaries newest first."""
        raise UnsupportedOperationException("Semantic Model history is not supported")

    def semantic_model_exists(self, identifier: NameIdentifier) -> bool:
        """Check if a Semantic Model with the given name exists in the catalog.

        Args:
            identifier (NameIdentifier): A Semantic Model identifier.

        Returns:
            bool: `True` if the Semantic Model exists, `False` otherwise.
        """
        try:
            self.load_semantic_model(identifier)
            return True
        except NoSuchSemanticModelException:
            return False

    @abstractmethod
    def create_semantic_model(
        self,
        identifier: NameIdentifier,
        comment: Optional[str],
        definition: SemanticModelDefinition,
        properties: Optional[dict[str, str]] = None,
    ) -> SemanticModel:
        """Create a Semantic Model in the catalog.

        Args:
            identifier (NameIdentifier):
                A Semantic Model identifier.
            comment (str, optional):
                The Semantic Model comment.
            definition (SemanticModelDefinition):
                The complete Ossie-compatible definition.
            properties (dict[str, str], optional):
                The Gravitino-specific properties. Defaults to `None`.

        Returns:
            SemanticModel: The created Semantic Model metadata.

        Raises:
            NoSuchTermException: If a selected metric term is missing or hidden.
            ForbiddenException: If permissions or publication policy block a binding change.
            IllegalArgumentException: If metric term names are invalid or duplicate
                after normalization, or a model administrator without term edit access
                changes a binding to an unapproved term.
            NoSuchSchemaException:
                If the schema does not exist.
            SemanticModelAlreadyExistsException:
                If the Semantic Model already exists.
            IllegalSemanticModelException:
                If the definition is invalid.
        """

    def import_ossie_document(
        self, namespace: Namespace, document: str, document_format: str = "yaml"
    ) -> SemanticModel:
        """Import standalone Apache Ossie document text as a new Semantic Model.

        The name comes from the document. Import never replaces an existing model.
        The server parses the declared format without falling back to another
        parser, and applies the same validation as :meth:`create_semantic_model`.
        A root ``GRAVITINO_PROPERTIES`` custom extension supplies model properties;
        other custom extensions and additional AI-context properties are preserved.

        Args:
            namespace (Namespace): The destination schema namespace.
            document (str): Raw document text, not a path or a JSON-encoded string.
            document_format (str): ``"yaml"`` (default) or ``"json"``.

        Returns:
            SemanticModel: The created model, including its definition and audit info.

        Raises:
            NoSuchTermException: If a selected metric term is missing or hidden.
            ForbiddenException: If permissions or publication policy block a binding change.
            IllegalArgumentException: If metric term names are invalid or duplicate
                after normalization, or a model administrator without term edit access
                changes a binding to an unapproved term. Also raised for blank text
                or an unsupported format.
            IllegalSemanticModelException: If the document or definition is invalid.
            NoSuchSchemaException: If the destination schema does not exist.
            SemanticModelAlreadyExistsException: If the model already exists.
            UnsupportedOperationException: If this catalog does not support import.
        """
        raise UnsupportedOperationException("Ossie import is not supported")

    def export_ossie_document(
        self,
        identifier: NameIdentifier,
        document_format: str = "yaml",
        revision: Optional[int | str] = None,
    ) -> str:
        """Export a Semantic Model as standalone Apache Ossie document text.

        The ``ossie-version`` property supplies the document version. Other model
        properties are encoded in a root ``GRAVITINO_PROPERTIES`` custom extension.
        The SDK returns the server's text without parsing or reformatting it.

        Args:
            identifier (NameIdentifier): The Semantic Model identifier.
            document_format (str): ``"yaml"`` (default) or ``"json"``.
            revision: A positive revision number or "latest"; None selects active.

        Returns:
            str: The serialized document in the requested format.

        Raises:
            IllegalArgumentException: If the format is unsupported.
            NoSuchSemanticModelException: If the model does not exist.
            IllegalSemanticModelException: If the model cannot be exported.
            UnsupportedOperationException: If this catalog does not support export.
        """
        raise UnsupportedOperationException("Ossie export is not supported")

    @abstractmethod
    def alter_semantic_model(
        self,
        identifier: NameIdentifier,
        *changes: SemanticModelChange,
        expected_revision: Optional[int] = None,
    ) -> SemanticModel:
        """Alter a Semantic Model in the catalog.

        All changes are applied atomically to the latest saved revision.
        Rename must be the only change when requested.

        Args:
            identifier (NameIdentifier): A Semantic Model identifier.
            *changes: The Semantic Model changes to apply.
            expected_revision: The latest revision on which the changes are based.
                Required when replacing the definition.

        Returns:
            SemanticModel: The updated Semantic Model metadata.

        Raises:
            NoSuchTermException: If a selected metric term is missing or hidden.
            ForbiddenException: If permissions or publication policy block a binding change.
            IllegalArgumentException: If metric term names are invalid or duplicate
                after normalization, or a model administrator without term edit access
                changes a binding to an unapproved term.
            NoSuchSemanticModelException:
                If the Semantic Model does not exist.
            SemanticModelAlreadyExistsException:
                If a rename targets an existing Semantic Model name.
            IllegalSemanticModelException:
                If the resulting definition is invalid.
        """

    @abstractmethod
    def drop_semantic_model(self, identifier: NameIdentifier) -> bool:
        """Drop a Semantic Model from the catalog.

        Args:
            identifier (NameIdentifier): A Semantic Model identifier.

        Returns:
            bool:
                `True` if the Semantic Model is dropped, `False` if it does not exist.
        """
