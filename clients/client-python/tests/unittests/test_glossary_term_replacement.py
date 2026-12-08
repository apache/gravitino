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

import json
import unittest
from io import BytesIO
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError

from gravitino.client.gravitino_client import GravitinoClient
from gravitino.constants.error import ErrorConstants
from gravitino.exceptions.base import TermVersionConflictException


class TestGlossaryTermReplacement(unittest.TestCase):
    """Exercise the glossary lifecycle through the public SDK and its HTTP transport."""

    def setUp(self):
        opener = patch("gravitino.utils.http_client.build_opener")
        self.open = opener.start().return_value.open
        self.addCleanup(opener.stop)
        self.respond(metalake={"name": "lake", "audit": {}, "properties": {}})
        self.client = GravitinoClient(
            "http://localhost:8090", "lake", check_version=False
        )
        self.addCleanup(self.client.close)

    def respond(self, **data):
        response = MagicMock()
        response.getcode.return_value = 200
        response.read.return_value = json.dumps({"code": 0, **data}).encode()
        self.open.return_value = response

    def test_replacement_lifecycle(self):
        name = "Old / term"
        self.respond(term={"revisionToken": "v2", "replacedBy": "Next"})
        self.assertEqual(self.client.deprecate_term(name, "Next", "v1"), "v2")
        request = self.open.call_args.args[0]
        self.assertTrue(request.full_url.endswith("/terms/Old%20%2F%20term"))
        self.assertEqual(
            json.loads(request.data),
            {
                "expectedRevision": "v1",
                "updates": [
                    {"@type": "setStatus", "status": "DEPRECATED"},
                    {"@type": "setReplacement", "replacement": "Next"},
                ],
            },
        )
        self.assertEqual(self.client.get_term_replacement(name), "Next")
        self.respond(term={"revisionToken": "v3"})
        self.assertEqual(self.client.clear_term_replacement(name, "Next", "v2"), "v3")
        self.assertEqual(
            json.loads(self.open.call_args.args[0].data),
            {
                "expectedRevision": "v2",
                "updates": [{"@type": "clearReplacement", "replacement": "Next"}],
            },
        )
        self.assertIsNone(self.client.get_term_replacement(name))
        self.client.deprecate_term(name)
        self.assertEqual(
            json.loads(self.open.call_args.args[0].data),
            {"updates": [{"@type": "setStatus", "status": "DEPRECATED"}]},
        )

    def test_conditional_conflict(self):
        error = {
            "code": ErrorConstants.OPTIMISTIC_LOCK_CONFLICT_CODE,
            "type": "TermVersionConflictException",
            "message": "stale",
            "stack": [],
        }
        self.open.side_effect = HTTPError(
            "http://localhost", 409, "conflict", {}, BytesIO(json.dumps(error).encode())
        )
        with self.assertRaises(TermVersionConflictException):
            self.client.clear_term_replacement("Old", "Next", "v1")
