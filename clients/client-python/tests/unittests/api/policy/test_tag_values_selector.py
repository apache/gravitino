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

from gravitino.api.policy.policy_association_selector import TagValuesSelector
from gravitino.dto.policy_dto import PolicyAssociationSelectorDTO
from gravitino.dto.requests.policy_tag_add_request import PolicyTagAddRequest


class TestTagValuesSelector(unittest.TestCase):
    def test_identity_and_immutable_values(self):
        values = ["finance", "risk", "finance", "Finance"]
        selector = TagValuesSelector(values)
        values[0] = "changed"
        self.assertEqual("TAG_VALUES", selector.type())
        self.assertEqual(("finance", "risk", "Finance"), selector.values())
        reordered = TagValuesSelector.of("Finance", "risk", "finance")
        self.assertEqual(selector, reordered)
        self.assertEqual(hash(selector), hash(reordered))
        self.assertNotEqual(selector, TagValuesSelector.of("finance"))

    def test_structure_validation(self):
        for values in [None, [], "finance", [None], [""], [" "], [1]]:
            with self.subTest(values=values), self.assertRaises(ValueError):
                TagValuesSelector(values)
        for selector_type, value, values in [
            ("TAG_VALUES", None, None),
            ("TAG_VALUES", "finance", ["risk"]),
            ("TAG_VALUE", "finance", ["risk"]),
            ("ALL_VALUES", None, ["risk"]),
        ]:
            with self.subTest(selector_type=selector_type), self.assertRaises(
                ValueError
            ):
                PolicyAssociationSelectorDTO(selector_type, value, values).validate()

    def test_request_roundtrip(self):
        selector = TagValuesSelector.of("finance", "risk", "finance")
        dto = PolicyAssociationSelectorDTO.from_selector(selector)
        self.assertEqual(
            {"type": "TAG_VALUES", "values": ["finance", "risk"]}, dto.to_dict()
        )
        restored = PolicyAssociationSelectorDTO.from_json(dto.to_json())
        self.assertEqual(selector, restored.to_selector())
        PolicyTagAddRequest(restored).validate()

    def test_legacy_reads_and_new_write_validation(self):
        for value in [" finance", "finance ", "x" * 257, "😀" * 129]:
            with self.subTest(value=value):
                selector = TagValuesSelector.of("risk", value)
                dto = PolicyAssociationSelectorDTO.from_selector(selector)
                restored = PolicyAssociationSelectorDTO.from_json(dto.to_json())
                self.assertEqual(selector, restored.to_selector())
                with self.assertRaises(ValueError):
                    PolicyTagAddRequest(restored).validate()
