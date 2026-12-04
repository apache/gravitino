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

from gravitino.api.policy.policy_association_selector import TagValueSelector
from gravitino.api.tag.tag_change import TagChange
from gravitino.api.tag.tag_value import TagValue
from gravitino.dto.policy_dto import PolicyAssociationSelectorDTO
from gravitino.dto.requests.tag_associate_request import TagValuePairRequest
from gravitino.dto.requests.tag_create_request import TagCreateRequest


class TestTagValue(unittest.TestCase):
    def test_value_validation_across_apis(self) -> None:
        validators = {
            "value": lambda value: TagValue("tag", value),
            "allowed_values": lambda value: TagChange.add_allowed_values(value),
            "create_request": lambda value: TagCreateRequest(
                _name="tag", _allowed_values=[value]
            ).validate(),
            "assignment_request": lambda value: TagValuePairRequest(
                "tag", value
            ).validate(),
            "selector": TagValueSelector.of,
            "selector_dto": lambda value: PolicyAssociationSelectorDTO(
                "TAG_VALUE", value
            ).validate(),
        }
        for name, validate in validators.items():
            for value in [
                "",
                " ",
                " value",
                "value ",
                "\tvalue",
                "value\n",
                "\u00a0finance",
                "finance\u00a0",
                "\u0085finance",
                "\u2007finance",
                "finance\u202f",
                "x" * 257,
                "😀" * 129,
                42,
            ]:
                with self.subTest(api=name, value=value), self.assertRaises(ValueError):
                    validate(value)
            for value in ["Finance", "finance", "with space", "x" * 256, "😀" * 128]:
                with self.subTest(api=name, value=value):
                    validate(value)

    def test_null_values_only_allowed_for_key_only_assignments(self) -> None:
        self.assertIsNone(TagValue("tag").value())
        TagValuePairRequest("tag").validate()
        TagCreateRequest(_name="tag").validate()
        PolicyAssociationSelectorDTO("ALL_VALUES").validate()
        for validate in [
            lambda: TagValue.validate_value(None),
            lambda: TagChange.add_allowed_values(None),
            lambda: TagCreateRequest(_name="tag", _allowed_values=[None]).validate(),
            lambda: TagValueSelector.of(None),
            lambda: PolicyAssociationSelectorDTO("TAG_VALUE").validate(),
        ]:
            with self.assertRaises(ValueError):
                validate()

    def test_values_preserve_case_and_report_whitespace(self) -> None:
        self.assertNotEqual(
            TagValueSelector.of("Finance"), TagValueSelector.of("finance")
        )
        with self.assertRaisesRegex(ValueError, "leading or trailing whitespace"):
            TagValue.validate_value(" finance")

    def test_unicode_whitespace_validation(self) -> None:
        # The Java test uses the same code points, including nonbreaking space U+00A0.
        for code_point in [
            0x0009,
            0x000A,
            0x000B,
            0x000C,
            0x000D,
            0x001C,
            0x001D,
            0x001E,
            0x001F,
            0x0020,
            0x0085,
            0x00A0,
            0x1680,
            0x2000,
            0x2001,
            0x2002,
            0x2003,
            0x2004,
            0x2005,
            0x2006,
            0x2007,
            0x2008,
            0x2009,
            0x200A,
            0x2028,
            0x2029,
            0x202F,
            0x205F,
            0x3000,
        ]:
            whitespace = chr(code_point)
            for value in [whitespace, whitespace + "finance", "finance" + whitespace]:
                with (
                    self.subTest(code_point=code_point, value=value),
                    self.assertRaises(ValueError),
                ):
                    TagValue("tag", value)
            internal = "left" + whitespace + "right"
            self.assertEqual(internal, TagValue("tag", internal).value())
        self.assertEqual("\u200bfinance", TagValue("tag", "\u200bfinance").value())
