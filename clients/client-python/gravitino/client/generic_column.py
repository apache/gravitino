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

from typing import Optional, cast

from gravitino.api.metadata_object import MetadataObject
from gravitino.api.metadata_objects import MetadataObjects
from gravitino.api.rel.column import Column
from gravitino.api.rel.expressions.expression import Expression
from gravitino.api.rel.types.type import Type
from gravitino.api.glossary.supports_terms import SupportsTerms
from gravitino.api.tag.supports_tags import SupportsTags
from gravitino.api.tag.tag import Tag
from gravitino.api.tag.tag_list import TagList
from gravitino.client.metadata_object_tag_operations import MetadataObjectTagOperations
from gravitino.client.metadata_object_term_operations import (
    MetadataObjectTermOperations,
)
from gravitino.utils import HTTPClient


class GenericColumn(Column, SupportsTags, SupportsTerms):
    """Represents a generic column."""

    def __init__(
        self,
        column: Column,
        rest_client: HTTPClient,
        metalake: str,
        catalog: str,
        schema: str,
        table: str,
    ):
        self._internal_column = column
        column_object = MetadataObjects.of(
            [catalog, schema, table, column.name()],
            MetadataObject.Type.COLUMN,
        )
        self._object_tag_operations = MetadataObjectTagOperations(
            metalake,
            column_object,
            rest_client,
        )
        self._object_term_operations = MetadataObjectTermOperations(
            metalake,
            column_object,
            rest_client,
        )

    def name(self) -> str:
        return self._internal_column.name()

    def data_type(self) -> Type:
        return self._internal_column.data_type()

    def comment(self) -> Optional[str]:
        return self._internal_column.comment()

    def nullable(self) -> bool:
        return self._internal_column.nullable()

    def auto_increment(self) -> bool:
        return self._internal_column.auto_increment()

    def generated(self) -> bool:
        return self._internal_column.generated()

    def default_value(self) -> Expression:
        return self._internal_column.default_value()

    def initial_default_value(self) -> Expression:
        return self._internal_column.initial_default_value()

    def __hash__(self) -> int:
        return hash(self._internal_column)

    def __eq__(self, value: object) -> bool:
        if not isinstance(value, GenericColumn):
            return False
        column = cast(GenericColumn, value)
        return self._internal_column == column._internal_column

    def supports_tags(self) -> SupportsTags:
        return self

    def supports_terms(self) -> SupportsTerms:
        return self

    def list_terms(self) -> list[str]:
        return self._object_term_operations.list_terms()

    def list_terms_info(self) -> list:
        return self._object_term_operations.list_terms_info()

    def associate_terms(
        self, terms_to_add: list[str], terms_to_remove: list[str]
    ) -> list[str]:
        return self._object_term_operations.associate_terms(
            terms_to_add, terms_to_remove
        )

    def list_tags(self) -> list[str]:
        return self._object_tag_operations.list_tags()

    def list_tags_with_visibility(self) -> TagList[str]:
        return self._object_tag_operations.list_tags_with_visibility()

    def list_tags_info(self) -> list[Tag]:
        return self._object_tag_operations.list_tags_info()

    def list_tags_info_with_visibility(self) -> TagList[Tag]:
        return self._object_tag_operations.list_tags_info_with_visibility()

    def get_tag(self, name: str) -> Tag:
        return self._object_tag_operations.get_tag(name)

    def assign_tags(
        self,
        tags_to_add: list[str | dict[str, str | None]] | None = None,
        tags_to_remove: list[str | dict[str, str | None]] | None = None,
    ) -> list[str]:
        return self._object_tag_operations.assign_tags(tags_to_add, tags_to_remove)

    def associate_tags(
        self, tags_to_add: list[str], tags_to_remove: list[str]
    ) -> list[str]:
        return self._object_tag_operations.associate_tags(tags_to_add, tags_to_remove)
