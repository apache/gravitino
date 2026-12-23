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

from gravitino.dto.responses.job_template_response import JobTemplateResponse
from gravitino.exceptions.base import IllegalArgumentException

_JOB_TEMPLATE = {
    "jobType": "shell",
    "name": "test_shell_job",
    "comment": "test shell job",
    "executable": "/tmp/test.sh",
    "arguments": [],
    "environments": {},
    "customFields": {},
    "scripts": [],
    "audit": {"creator": "anonymous", "createTime": "2025-01-01T00:00:00Z"},
}


class TestJobTemplateResponse(unittest.TestCase):
    def test_job_template_response_preserves_code(self) -> None:
        response = JobTemplateResponse.from_json(
            json.dumps({"code": 7, "jobTemplate": _JOB_TEMPLATE}),
            infer_missing=True,
        )
        self.assertEqual(7, response.code())

    def test_job_template_response_negative_code_invalid(self) -> None:
        response = JobTemplateResponse.from_json(
            json.dumps({"code": -1, "jobTemplate": _JOB_TEMPLATE}),
            infer_missing=True,
        )
        self.assertEqual(-1, response.code())
        with self.assertRaises(IllegalArgumentException):
            response.validate()
