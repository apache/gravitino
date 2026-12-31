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
import threading
import time
import traceback
import unittest
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from http.client import RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from multiprocessing import get_context
from unittest.mock import patch

from gravitino import Catalog, GravitinoAdminClient, GravitinoClient, NameIdentifier
from gravitino.audit.caller_context import CallerContext, CallerContextHolder
from gravitino.audit.fileset_audit_constants import FilesetAuditConstants
from gravitino.audit.fileset_data_operation import FilesetDataOperation
from gravitino.auth.default_oauth2_token_provider import DefaultOAuth2TokenProvider
from gravitino.client.fileset_catalog import FilesetCatalog
from gravitino.client.gravitino_metalake import GravitinoMetalake
from gravitino.dto.audit_dto import AuditDTO
from gravitino.dto.metalake_dto import MetalakeDTO
from gravitino.exceptions.base import (
    HTTPResponseException,
    ServiceUnavailableException,
    UnauthorizedException,
)
from gravitino.exceptions.handlers.oauth_error_handler import OAUTH_ERROR_HANDLER
from gravitino.exceptions.handlers.rest_error_handler import REST_ERROR_HANDLER
from gravitino.namespace import Namespace
from gravitino.utils.http_client import HTTPClient


def _request_status(origin, endpoint):
    return (
        HTTPClient(origin)
        .get(endpoint, timeout=2, error_handler=REST_ERROR_HANDLER)
        .status_code
    )


class _ErrorServer(BaseHTTPRequestHandler):
    def do_POST(self):  # pylint: disable=invalid-name
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path.partition("?")[0] != "/private-token":
            # Accept a job submission, then lose its response.
            self.server.jobs.append((self.path, json.loads(body)))
            return

        token = self.server.oauth_token
        self.send_response(200 if token else 503)
        self.end_headers()
        if token:
            self.wfile.write(
                json.dumps(
                    {"access_token": token, "token_type": "bearer", "expires_in": 60}
                ).encode()
            )

    def do_GET(self):  # pylint: disable=invalid-name
        """Serve deliberately malformed responses and valid domain errors."""
        self.server.paths.append(self.path)
        self.server.operation = self.headers.get(
            FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION
        )
        if self.server.replies:
            status, body = self.server.replies.pop(0)
            self.send_response(status)
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/slow":
            self.send_response(200)
            self.end_headers()
            for _ in range(10):
                self.wfile.write(b"x")
                self.wfile.flush()
                time.sleep(0.04)
            return
        if self.path == "/success":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')
            return
        payloads = {
            "/html": b"<html>private-response</html>",
            "/empty": b"",
            "/text": b"private-response",
            "/gravitino": b'{"code":1011,"type":"UnauthorizedException","message":"denied","stack":null}',
            "/oauth": b'{"error":"invalid_client"}',
        }
        self.send_response(401 if self.path in ("/oauth", "/gravitino") else 502)
        # Valid JSON must work even when an intermediary mislabels its content type.
        self.send_header("Content-Type", "text/html")
        if self.path in ("/truncated", "/timeout"):
            self.send_header("Content-Length", "100")
        self.end_headers()
        if self.path == "/timeout":
            self.wfile.flush()
            self.server.release.wait(5)
        else:
            self.wfile.write(payloads.get(self.path, b"private-partial"))

    def log_message(self, format, *args):  # pylint: disable=redefined-builtin
        """Keep fixture request logging out of test output."""


class TestHTTPClientErrors(unittest.TestCase):
    def setUp(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _ErrorServer)
        self.server.release = threading.Event()
        self.server.replies = []
        self.server.paths = []
        self.server.jobs = []
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()
        self.addCleanup(self._stop_server)
        self.environment = patch.dict(
            "os.environ", {"no_proxy": "127.0.0.1", "NO_PROXY": "127.0.0.1"}
        )
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.origin = f"http://127.0.0.1:{self.server.server_port}"
        self.client = HTTPClient(self.origin)

    def _retry_client(self, attempts=3, **settings):
        config = {"gravitino_client_max_attempts": attempts, **settings}
        client = HTTPClient(self.origin, client_config=config)
        self.addCleanup(client.close)
        return client

    def test_attempt_limit_includes_initial_version_read(self):
        busy = (
            503,
            b'{"code":1013,"type":"ServiceUnavailableException","message":"busy"}',
        )
        version = (
            200,
            b'{"code":0,"version":{"version":"2.1.0","compileDate":"today","gitCommit":"test"}}',
        )
        for attempts in (1, 2, 3):
            with self.subTest(attempts=attempts):
                self.server.replies = [busy, busy, version]
                self.server.paths.clear()
                config = (
                    {} if attempts == 1 else {"gravitino_client_max_attempts": attempts}
                )
                client = GravitinoAdminClient(
                    self.origin, check_version=False, client_config=config
                )
                self.addCleanup(client.close)
                if attempts == 3:
                    self.assertEqual("2.1.0", client.get_server_version().version())
                else:
                    with self.assertRaises(ServiceUnavailableException):
                        client.get_server_version()
                self.assertEqual(["/api/version"] * attempts, self.server.paths)

    def test_metadata_reads_have_independent_attempt_limits(self):
        self.server.replies = [
            (502, b"<html>gateway</html>"),
            (200, b'{"code":0,"metalake":{"name":"lake","properties":{},"audit":{}}}'),
            (429, b""),
            (200, b'{"code":0,"identifiers":[{"namespace":["lake"],"name":"files"}]}'),
            (504, b""),
            (
                200,
                b'{"code":0,"catalog":{"name":"files","type":"fileset","provider":"hadoop",'
                b'"properties":{},"comment":"","audit":{}}}',
            ),
        ]
        client = GravitinoClient(
            self.origin,
            "lake",
            check_version=False,
            client_config={"gravitino_client_max_attempts": 2},
        )
        self.addCleanup(client.close)
        self.assertEqual(["files"], client.list_catalogs())
        self.assertEqual("files", client.load_catalog("files").name())
        self.assertEqual(
            ["/api/metalakes/lake"] * 2
            + ["/api/metalakes/lake/catalogs"] * 2
            + ["/api/metalakes/lake/catalogs/files"] * 2,
            self.server.paths,
        )

    def test_lost_job_response_is_not_replayed(self):
        lake = GravitinoMetalake(
            MetalakeDTO("lake", None, {}, None), self._retry_client()
        )
        with self.assertRaises(RemoteDisconnected):
            lake.run_job("job", {})
        payload = {"jobTemplateName": "job", "jobConf": {}}
        self.assertEqual([("/api/metalakes/lake/jobs/runs", payload)], self.server.jobs)

    def test_fileset_rename_get_is_not_replayed(self):
        catalog = FilesetCatalog(
            Namespace.of("lake"),
            name="files",
            catalog_type=Catalog.Type.FILESET,
            provider="hadoop",
            audit=AuditDTO(),
            rest_client=self._retry_client(),
        )
        header = FilesetAuditConstants.HTTP_HEADER_FILESET_DATA_OPERATION
        operation = FilesetDataOperation.RENAME.name
        CallerContextHolder.set(CallerContext({header: operation}))
        self.server.replies = [(503, b"")]
        with self.assertRaises(HTTPResponseException):
            catalog.get_file_location(NameIdentifier.of("schema", "fileset"), "/file")
        self.assertEqual(operation, self.server.operation)
        self.assertEqual(1, len(self.server.paths))
        self.assertIsNone(CallerContextHolder.get())

    def test_progressing_body_can_finish_after_budget(self):
        client = self._retry_client(attempts=2, gravitino_client_retry_timeout=0.25)
        start = time.monotonic()
        response = client.get("slow", retry_safe=True)
        self.assertGreater(time.monotonic() - start, 0.25)
        self.assertEqual(b"x" * 10, response.body)
        self.assertEqual(["/slow"], self.server.paths)

    def _stop_server(self):
        self.server.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)
        self.assertFalse(self.thread.is_alive())

    def test_gateway_responses_and_recovery(self):
        for endpoint in ("html", "empty", "text", "truncated", "timeout"):
            with self.subTest(endpoint=endpoint):
                self.server.release.clear()
                with self.assertRaises(HTTPResponseException) as raised:
                    self.client.get(
                        endpoint, timeout=0.2, error_handler=REST_ERROR_HANDLER
                    )
                self.assertEqual(502, raised.exception.status_code)
                self.assertEqual("GET", raised.exception.request_method)
                self.assertEqual(self.origin, raised.exception.endpoint)
                self.assertNotIn(
                    "private-", "".join(traceback.format_exception(raised.exception))
                )
                if endpoint in ("truncated", "timeout"):
                    self.assertIn("Unable to read", str(raised.exception))
                self.server.release.set()
                self.assertEqual({"ok": True}, self.client.get("success").json())

    def test_error_propagation_keeps_process_pool_usable(self):
        with ProcessPoolExecutor(
            max_workers=1, mp_context=get_context("spawn")
        ) as pool:
            with self.assertRaises(HTTPResponseException) as raised:
                pool.submit(_request_status, self.origin, "empty").result(timeout=10)
            self.assertEqual(502, raised.exception.status_code)
            self.assertEqual("GET", raised.exception.request_method)
            self.assertEqual(self.origin, raised.exception.endpoint)
            self.assertEqual(
                f"HTTP 502 for GET {self.origin}: Empty error response",
                str(raised.exception),
            )
            self.assertEqual(
                200,
                pool.submit(_request_status, self.origin, "success").result(timeout=10),
            )

    def test_domain_errors_with_mislabeled_content_type(self):
        for endpoint, handler in (
            ("gravitino", REST_ERROR_HANDLER),
            ("oauth", OAUTH_ERROR_HANDLER),
        ):
            with self.subTest(endpoint=endpoint):
                with self.assertRaises(UnauthorizedException):
                    self.client.get(endpoint, error_handler=handler)

    def test_oauth_provider_preserves_http_failure_and_recovers(self):
        # pylint: disable=protected-access
        credential, path = "client:private-secret", "private-token?secret=value"
        self.server.oauth_token = None
        with self.assertRaises(HTTPResponseException) as acquisition:
            DefaultOAuth2TokenProvider(self.origin, credential, "test", path)

        self.server.oauth_token = "initial"
        provider = DefaultOAuth2TokenProvider(self.origin, credential, "test", path)
        self.addCleanup(provider.close)
        self.assertEqual(b"Bearer initial", provider.get_token_data())
        provider._token = replace(provider._token, renew_at=0)
        cached = provider._token
        self.server.oauth_token = None
        with self.assertRaises(HTTPResponseException) as renewal:
            provider.get_token_data()
        self.assertIs(cached, provider._token)

        for error in (acquisition.exception, renewal.exception):
            self.assertIs(type(error), HTTPResponseException)
            self.assertEqual(503, error.status_code)
            self.assertEqual("POST", error.request_method)
            self.assertEqual(self.origin, error.endpoint)
            self.assertEqual(
                f"HTTP 503 for POST {self.origin}: OAuth2 token acquisition failed",
                str(error),
            )
            self.assertIsNone(error.__context__)
            self.assertIsNone(error.__cause__)
            diagnostic = "".join(traceback.format_exception(error))
            self.assertNotIn("private-", diagnostic)
            self.assertNotIn("secret=value", diagnostic)

        self.server.oauth_token = "recovered"
        self.assertEqual(b"Bearer recovered", provider.get_token_data())
