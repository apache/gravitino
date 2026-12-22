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

"""Tests that every MCP tool declares accurate tool annotations."""

import asyncio
import unittest

from mcp_server.client.factory import RESTClientFactory
from mcp_server.client.plain.plain_rest_client_operation import (
    PlainRESTClientOperation,
)
from mcp_server.core.setting import Setting
from mcp_server.server import GravitinoMCPServer
from tests.unit.tools import MockOperation

# Tools that delete, replace, disable or undo something, or run a job whose
# code can change data outside Gravitino. Changing this list changes what
# clients ask the user to confirm, so keep it explicit.
EXPECTED_DESTRUCTIVE_TOOLS = frozenset(
    {
        "alter_catalog",
        "alter_fileset",
        "alter_model",
        "alter_model_version",
        "alter_model_version_by_alias",
        "alter_ontology",
        "alter_ontology_mapping",
        "alter_schema",
        "alter_semantic_model",
        "alter_table",
        "alter_tag",
        "alter_topic",
        "cancel_job",
        "delete_model",
        "delete_model_version",
        "delete_model_version_by_alias",
        "delete_tag",
        "delete_topic",
        "disassociate_policy_from_tag",
        "disassociate_tag_from_metadata",
        "drop_catalog",
        "drop_fileset",
        "drop_ontology",
        "drop_ontology_mapping",
        "drop_schema",
        "drop_semantic_model",
        "drop_table",
        "run_job",
        "set_catalog_in_use",
    }
)


class TestToolAnnotations(unittest.TestCase):
    """Every registered tool tells clients whether it reads, adds or destroys."""

    @classmethod
    def setUpClass(cls):
        RESTClientFactory.set_rest_client(MockOperation)
        try:
            server = GravitinoMCPServer(Setting(metalake="ml"))
            cls.tools = asyncio.run(server.mcp.list_tools())
        finally:
            RESTClientFactory.set_rest_client(PlainRESTClientOperation)

    def test_every_tool_sets_all_hints(self):
        self.assertTrue(self.tools)
        for tool in self.tools:
            with self.subTest(tool=tool.name):
                annotations = tool.annotations
                self.assertIsNotNone(annotations)
                self.assertIsNotNone(annotations.readOnlyHint)
                self.assertIsNotNone(annotations.destructiveHint)
                self.assertIsNotNone(annotations.idempotentHint)

    def test_read_only_tools_are_not_destructive(self):
        for tool in self.tools:
            if tool.annotations.readOnlyHint:
                with self.subTest(tool=tool.name):
                    self.assertFalse(tool.annotations.destructiveHint)
                    self.assertTrue(tool.annotations.idempotentHint)

    def test_write_tools_are_not_idempotent(self):
        # No write tool is safe to retry blindly: a repeated create fails, a
        # repeated alter can apply a change twice, and a repeated run_job
        # starts another job.
        for tool in self.tools:
            if not tool.annotations.readOnlyHint:
                with self.subTest(tool=tool.name):
                    self.assertFalse(tool.annotations.idempotentHint)

    def test_destructive_tools(self):
        destructive_tools = {
            tool.name
            for tool in self.tools
            if not tool.annotations.readOnlyHint
            and tool.annotations.destructiveHint
        }
        self.assertEqual(destructive_tools, EXPECTED_DESTRUCTIVE_TOOLS)
