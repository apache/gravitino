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

import unittest

from gravitino.api.tag.tag_change import TagChange
from gravitino.api.tag.tag_value import TagValue
from gravitino.client.dto_converters import DTOConverters
from gravitino.dto.requests.tag_update_request import TagUpdateRequest
from gravitino.dto.requests.tag_associate_request import TagValuePairRequest
from gravitino.exceptions.base import IllegalArgumentException


class TestTagChange(unittest.TestCase):
    def test_append_allowed_values(self) -> None:
        change = TagChange.add_allowed_values("Finance", "finance")
        request = DTOConverters.to_tag_update_request(change)
        request.validate()
        self.assertEqual(change, request.tag_change())
        self.assertEqual(
            {"@type": "addAllowedValues", "values": ["Finance", "finance"]},
            request.to_dict(),
        )
        self.assertEqual(
            change,
            TagUpdateRequest.AddAllowedValuesRequest.from_json(
                request.to_json()
            ).tag_change(),
        )
        for values in [(), (" value",), ("value ",), ("x" * 257,), (None,)]:
            with self.subTest(values=values), self.assertRaises(
                IllegalArgumentException
            ):
                TagChange.add_allowed_values(*values)

    def test_value_boundaries(self) -> None:
        self.assertEqual("x" * 256, TagValue("tag", "x" * 256).value())
        self.assertNotEqual(TagValue("tag", "Value"), TagValue("tag", "value"))
        for value in [" value", "value ", "\tvalue", "value\n", "x" * 257]:
            with self.assertRaises(ValueError):
                TagValue.validate_value(value)
            with self.assertRaises(ValueError):
                TagValuePairRequest("tag", value).validate()

    def test_rename(self) -> None:
        expected_new_name = "new_name"
        tag_change = TagChange.rename(expected_new_name)
        self.assertEqual(expected_new_name, tag_change.new_name)
        self.assertEqual(f"RENAMETAG {expected_new_name}", str(tag_change))

    def test_update_comment(self) -> None:
        expected_new_comment = "new_comment"
        tag_change = TagChange.update_comment(expected_new_comment)
        self.assertEqual(expected_new_comment, tag_change.new_comment)
        self.assertEqual(f"UPDATETAGCOMMENT {expected_new_comment}", str(tag_change))

    def test_set_property(self) -> None:
        expected_property = "property"
        expected_value = "value"
        tag_change = TagChange.set_property(expected_property, expected_value)
        self.assertEqual(expected_property, tag_change.name)
        self.assertEqual(expected_value, tag_change.value)
        self.assertEqual(
            f"SETTAGPROPERTY {expected_property} = {expected_value}", str(tag_change)
        )

    def test_remove_property(self) -> None:
        expected_property = "property"
        tag_change = TagChange.remove_property(expected_property)
        self.assertEqual(expected_property, tag_change.removed_property)
        self.assertEqual(f"REMOVETAGPROPERTY {expected_property}", str(tag_change))
