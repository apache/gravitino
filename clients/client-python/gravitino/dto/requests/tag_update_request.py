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

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field

from dataclasses_json import config, dataclass_json

from gravitino.api.tag.tag_change import TagChange
from gravitino.rest.rest_message import RESTRequest
from gravitino.utils.precondition import Precondition


@dataclass
@dataclass_json
class TagUpdateRequestBase(RESTRequest, ABC):
    _type: str = field(init=False, metadata=config(field_name="@type"))

    @abstractmethod
    def tag_change(self) -> TagChange:
        """
        Returns the tag change.

        Raises:
            NotImplementedError: if the method is not implemented.

        Returns:
            TagUpdateRequestBase: the tag change.
        """
        raise NotImplementedError()


class TagUpdateRequest:
    """Request to update a tag."""

    @dataclass_json
    @dataclass
    class AddAllowedValuesRequest(TagUpdateRequestBase):
        """Append allowed values without replacing existing values."""

        values: list[str]

        def __post_init__(self) -> None:
            self._type = "addAllowedValues"

        def validate(self) -> None:
            self.tag_change()

        def tag_change(self) -> TagChange.AddAllowedValues:
            Precondition.check_argument(
                isinstance(self.values, (list, tuple)),
                "Allowed values must be a list or tuple and must not be null",
            )
            return TagChange.add_allowed_values(*self.values)

    @dataclass_json
    @dataclass
    class RenameTagRequest(TagUpdateRequestBase):
        """The tag update request for renaming a tag."""

        _new_name: str = field(init=True, metadata=config(field_name="newName"))

        def __post_init__(self) -> None:
            self._type = "rename"

        def validate(self) -> None:
            """
            Validate the request.

            Raises:
                ValueError: If the request is invalid, this exception is thrown.
            """
            Precondition.check_string_not_empty(
                self._new_name,
                '"newName" must not be blank',
            )

        @property
        def new_name(self) -> str:
            return self._new_name

        def tag_change(self) -> TagChange.RenameTag:
            return TagChange.rename(self._new_name)

    @dataclass_json
    @dataclass
    class UpdateTagCommentRequest(TagUpdateRequestBase):
        """The tag update request for updating a tag comment."""

        _new_comment: str = field(metadata=config(field_name="newComment"))

        def __post_init__(self) -> None:
            self._type = "updateComment"

        def validate(self) -> None:
            """
            Validate the request.

            Raises:
                ValueError: If the request is invalid, this exception is thrown.
            """
            # always pass
            pass

        @property
        def new_comment(self) -> str:
            return self._new_comment

        def tag_change(self) -> TagChange.UpdateTagComment:
            return TagChange.UpdateTagComment(self._new_comment)

    @dataclass_json
    @dataclass
    class SetTagPropertyRequest(TagUpdateRequestBase):
        """The tag update request for setting a tag property."""

        _property: str = field(metadata=config(field_name="property"))
        _value: str = field(metadata=config(field_name="value"))

        def __post_init__(self) -> None:
            self._type = "setProperty"

        def validate(self) -> None:
            """
            Validate the request.

            Raises:
                ValueError: If the request is invalid, this exception is thrown.
            """
            Precondition.check_string_not_empty(
                self._property,
                '"property" must not be blank',
            )
            Precondition.check_string_not_empty(
                self._value,
                '"value" must not be blank',
            )

        @property
        def prop(self) -> str:
            return self._property

        @property
        def value(self) -> str:
            return self._value

        def tag_change(self) -> TagChange.SetProperty:
            return TagChange.set_property(self._property, self._value)

    @dataclass_json
    @dataclass
    class RemoveTagPropertyRequest(TagUpdateRequestBase):
        """The tag update request for removing a tag property."""

        _property: str = field(metadata=config(field_name="property"))

        def __post_init__(self) -> None:
            self._type = "removeProperty"

        def validate(self) -> None:
            """
            Validate the request.

            Raises:
                ValueError: If the request is invalid, this exception is thrown.
            """
            Precondition.check_string_not_empty(
                self._property,
                '"property" must not be blank',
            )

        @property
        def prop(self) -> str:
            return self._property

        def tag_change(self) -> TagChange.RemoveProperty:
            return TagChange.remove_property(self._property)
