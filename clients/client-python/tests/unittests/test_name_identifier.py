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

from gravitino import NameIdentifier
from gravitino.exceptions.base import (
    IllegalNameIdentifierException,
    IllegalNamespaceException,
)
from gravitino.namespace import Namespace
from tests.unittests.mock_base import mock_name_identifier_json


class TestNameIdentifier(unittest.TestCase):
    def test_name_identifier_hash(self):
        name_identifier1: NameIdentifier = NameIdentifier.of(
            "test_metalake", "test_catalog", "test_schema", "test_fileset1"
        )
        name_identifier2: NameIdentifier = NameIdentifier.of(
            "test_metalake", "test_catalog", "test_schema", "test_fileset2"
        )
        identifier_dict = {name_identifier1: "test1", name_identifier2: "test2"}

        self.assertEqual("test1", identifier_dict.get(name_identifier1))
        self.assertNotEqual("test2", identifier_dict.get(name_identifier1))

    def test_from_json_name_identifier(self):
        test_name = "test_name_identifier"
        test_namespace_levels = ["1", "2", "3", "4"]

        json_data = mock_name_identifier_json(test_name, test_namespace_levels)

        name_identifier = NameIdentifier.from_json(json_data, infer_missing=True)

        self.assertEqual(test_name, name_identifier.name())
        self.assertEqual(test_namespace_levels, name_identifier.namespace().levels())

    def test_empty_or_null_name_rejected(self):
        for create in (
            lambda: NameIdentifier.parse("catalog."),
            lambda: NameIdentifier.of("catalog", ""),
            lambda: NameIdentifier.of(None),
            lambda: NameIdentifier.builder(Namespace.empty(), None),
            lambda: NameIdentifier.builder(None, "catalog"),
        ):
            with self.assertRaises(IllegalNameIdentifierException):
                create()

    def test_namespace_levels_validated_and_copied(self):
        for levels in ([""], [None], [123], None):
            with self.assertRaises(IllegalNamespaceException):
                Namespace.from_json(levels)
        namespace = Namespace.of("catalog", "schema")
        namespace.levels().clear()
        self.assertEqual(["catalog", "schema"], namespace.levels())
