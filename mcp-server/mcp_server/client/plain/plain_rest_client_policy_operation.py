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

from mcp_server.client import PolicyOperation
from mcp_server.client.plain.exception import GravitinoException
from mcp_server.client.plain.utils import (
    encode_path_segment,
    extract_content_from_response,
    extract_response,
    response_content,
)


class PlainRESTClientPolicyOperation(PolicyOperation):
    """
    Implementation of PolicyOperation using a plain REST client.
    """

    def __init__(self, metalake_name: str, rest_client):
        self.metalake_name = metalake_name
        self.rest_client = rest_client

    async def get_list_of_policies(self) -> str:
        response = await self.rest_client.get(
            f"/api/metalakes/{encode_path_segment(self.metalake_name)}/policies?details=true"
        )
        return extract_content_from_response(response, "policies", [])

    async def load_policy(
        self,
        policy_name: str,
    ) -> str:
        response = await self.rest_client.get(
            f"/api/metalakes/{encode_path_segment(self.metalake_name)}/policies/{encode_path_segment(policy_name)}"
        )
        return extract_content_from_response(response, "policy", {})

    async def list_policies_for_tag(self, tag_name: str) -> str:
        response = await self.rest_client.get(
            f"/api/metalakes/{encode_path_segment(self.metalake_name)}"
            f"/tags/{encode_path_segment(tag_name)}/policies?details=true"
        )
        return extract_content_from_response(response, "associations", [])

    async def associate_policy_with_tag(
        self, tag_name: str, policy_name: str, selector: dict
    ) -> str:
        response = await self.rest_client.post(
            f"/api/metalakes/{encode_path_segment(self.metalake_name)}"
            f"/tags/{encode_path_segment(tag_name)}"
            f"/policies/{encode_path_segment(policy_name)}",
            json={"selector": selector},
        )
        return extract_response(response)

    async def disassociate_policy_from_tag(
        self, tag_name: str, policy_name: str
    ) -> str:
        response = await self.rest_client.delete(
            f"/api/metalakes/{encode_path_segment(self.metalake_name)}"
            f"/tags/{encode_path_segment(tag_name)}"
            f"/policies/{encode_path_segment(policy_name)}"
        )
        if response.status_code != 204:
            payload = response_content(response)
            code = payload.get("code") if isinstance(payload, dict) else None
            if (
                response.status_code != 200
                or not isinstance(code, int)
                or isinstance(code, bool)
                or code != 0
            ):
                raise GravitinoException(
                    "Expected HTTP 200 with Gravitino code 0"
                )
        return json.dumps(
            {"policy": policy_name, "tag": tag_name, "removed": True}
        )

    async def list_tags_for_policy(self, policy_name: str) -> str:
        response = await self.rest_client.get(
            f"/api/metalakes/{encode_path_segment(self.metalake_name)}"
            f"/policies/{encode_path_segment(policy_name)}/tags?details=true"
        )
        return extract_content_from_response(response, "associations", [])
