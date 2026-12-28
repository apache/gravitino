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

from gravitino.api.rel.indexes.index import Index
from gravitino.api.rel.indexes.indexes import Indexes
from gravitino.dto.rel.indexes.index_dto import IndexDTO


class TestIndexes(unittest.TestCase):
    def test_indexes_class_vars(self):
        self.assertEqual(Indexes.EMPTY_INDEXES, [])
        self.assertEqual(Indexes.DEFAULT_MYSQL_PRIMARY_KEY_NAME, "PRIMARY")

    def test_indexes_create_index(self):
        field_names = [["col_1"], ["col_2"]]
        unique = Indexes.unique(name="unique", field_names=field_names, properties={})
        primary = Indexes.primary(
            name="primary", field_names=field_names, properties={}
        )
        mysql_primary = Indexes.create_mysql_primary_key(
            field_names=field_names, properties={}
        )

        self.assertIs(unique.type(), Index.IndexType.UNIQUE_KEY)
        self.assertIs(primary.type(), Index.IndexType.PRIMARY_KEY)
        self.assertIs(mysql_primary.type(), Index.IndexType.PRIMARY_KEY)

        self.assertEqual(unique.name(), "unique")
        self.assertEqual(primary.name(), "primary")
        self.assertEqual(mysql_primary.name(), "PRIMARY")

        self.assertListEqual(unique.field_names(), field_names)
        self.assertListEqual(primary.field_names(), field_names)
        self.assertListEqual(mysql_primary.field_names(), field_names)

    def test_index_equality_and_hash(self):
        index = Indexes.unique("idx", [["a"], ["b", "c"]], {"k": "v"})
        same = Indexes.unique("idx", [["a"], ["b", "c"]], {"k": "v"})

        self.assertEqual(index, same)
        self.assertEqual(hash(index), hash(same))
        self.assertEqual(len({index, same}), 1)

        self.assertNotEqual(
            index, Indexes.primary("idx", [["a"], ["b", "c"]], {"k": "v"})
        )
        self.assertNotEqual(
            index, Indexes.unique("other", [["a"], ["b", "c"]], {"k": "v"})
        )
        self.assertNotEqual(index, Indexes.unique("idx", [["a"]], {"k": "v"}))
        self.assertNotEqual(index, Indexes.unique("idx", [["a"], ["b", "c"]], {}))
        self.assertNotEqual(index, "idx")

        unnamed = Indexes.unique(None, [["a"]], {"k1": "v1", "k2": "v2"})
        unnamed_same = Indexes.unique(None, [["a"]], {"k2": "v2", "k1": "v1"})
        self.assertEqual(unnamed, unnamed_same)
        self.assertEqual(hash(unnamed), hash(unnamed_same))

        dto = IndexDTO(
            Index.IndexType.UNIQUE_KEY, "idx", [["a"], ["b", "c"]], {"k": "v"}
        )
        self.assertNotEqual(index, dto)
        self.assertNotEqual(dto, index)

    def test_index_equality_and_hash_stable_after_mutation(self):
        field_names = [["a"], ["b", "c"]]
        properties = {"k": "v"}
        index = Indexes.unique("idx", field_names, properties)
        expected = Indexes.unique("idx", [["a"], ["b", "c"]], {"k": "v"})
        indexes = {index}
        original_hash = hash(index)

        field_names[0].append("mutated")
        field_names.append(["mutated"])
        properties["k"] = "mutated"

        self.assertIn(index, indexes)
        self.assertEqual(index, expected)
        self.assertEqual(hash(index), original_hash)
        self.assertEqual(index.field_names(), [["a"], ["b", "c"]])
        self.assertEqual(index.properties(), {"k": "v"})

        returned_field_names = index.field_names()
        returned_properties = index.properties()
        returned_field_names[0].append("mutated")
        returned_field_names.append(["mutated"])
        returned_properties["k"] = "mutated"

        self.assertIn(index, indexes)
        self.assertEqual(index, expected)
        self.assertEqual(hash(index), original_hash)
        self.assertEqual(index.field_names(), [["a"], ["b", "c"]])
        self.assertEqual(index.properties(), {"k": "v"})
