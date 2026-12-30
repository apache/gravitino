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
import os
import pickle
import threading
import traceback
import unittest
from http.client import IncompleteRead
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

from gravitino.exceptions.base import (
    BadRequestException,
    HTTPResponseException,
    RESTException,
    UnauthorizedException,
)
from gravitino.exceptions.handlers.error_handler import ErrorHandler
from gravitino.exceptions.handlers.oauth_error_handler import OAUTH_ERROR_HANDLER
from gravitino.exceptions.handlers.rest_error_handler import REST_ERROR_HANDLER
from gravitino.utils.http_client import HTTPClient


class TestHTTPClientErrors(unittest.TestCase):
    @staticmethod
    def _error(body):
        return HTTPError(
            "https://user:password@example.com/private?secret=value",
            502,
            "private-reason",
            {"Set-Cookie": "private-cookie"},
            BytesIO(body),
        )

    def _request(self, error, handler=REST_ERROR_HANDLER, method="get", host=None):
        with patch("gravitino.utils.http_client.build_opener") as opener:
            opener.return_value.open.side_effect = error
            client = HTTPClient(host or "https://user:password@example.com:8443")
            return getattr(client, method)(
                "private-path?secret=value#fragment",
                headers={"Authorization": "Bearer private-token"},
                error_handler=handler,
            )

    def test_invalid_responses_preserve_safe_context(self):
        payloads = [
            b"",
            b"  ",
            b"<html>private-body</html>",
            b"private-body",
            b"{",
            b"\xff",
            b"null",
            b"[]",
            b'"text"',
            b"42",
            b"{}",
            b'{"code":1011}',
            b'{"code":true,"type":"X","message":"X"}',
            b'{"code":-1,"type":"X","message":"X"}',
            b'{"code":"1011","type":"X","message":"X"}',
            b'{"code":1011,"type":1,"message":"X"}',
            b'{"code":1011,"type":"X","message":{}}',
            b'{"code":1011,"type":"X","message":"X","stack":[1]}',
            b'{"code":"1011","type":"X","message":"X","_code":1011}',
            b'{"error":1}',
            b'{"error":1,"_type":"invalid_client"}',
            b'{"error":"invalid_client","error_description":[]}',
            b'{"error":"unknown","stack":true}',
            b"private-body" * 10000,
            b"[" * 10000 + b"]" * 10000,
        ]
        for payload in payloads:
            with self.subTest(payload=payload[:60]):
                error = self._error(payload)
                with self.assertRaises(HTTPResponseException) as raised:
                    self._request(error)
                exception = raised.exception
                self.assertIsInstance(exception, RESTException)
                self.assertEqual(502, exception.status_code)
                self.assertEqual("GET", exception.request_method)
                self.assertEqual("https://example.com:8443", exception.endpoint)
                diagnostic = "".join(traceback.format_exception(exception))
                for private in (
                    "password",
                    "private-path",
                    "secret=value",
                    "fragment",
                    "private-token",
                    "private-body",
                    "private-reason",
                    "private-cookie",
                    "JSONDecodeError",
                    "RecursionError",
                    "HTTPError:",
                ):
                    self.assertNotIn(private, diagnostic)
                self.assertTrue(error.closed)

    def test_exception_pickle_round_trip(self):
        original = HTTPResponseException(
            502, "GET", "https://example.com:8443", "Empty error response"
        )
        original.detail = "safe context"
        restored = pickle.loads(pickle.dumps(original))
        self.assertIs(type(original), type(restored))
        self.assertEqual(original.args, restored.args)
        self.assertEqual(str(original), str(restored))
        for name in ("status_code", "request_method", "endpoint", "detail"):
            self.assertEqual(getattr(original, name), getattr(restored, name))

    def test_read_failures_keep_http_status(self):
        for failure in (
            IncompleteRead(b"private-partial", 20),
            OSError("private"),
            TimeoutError("private"),
        ):
            with self.subTest(failure=type(failure).__name__):
                error = self._error(b"")
                error.read = Mock(side_effect=failure)
                with self.assertRaises(HTTPResponseException) as raised:
                    self._request(error, method="post")
                self.assertEqual(502, raised.exception.status_code)
                self.assertEqual("POST", raised.exception.request_method)
                self.assertIn("Unable to read", str(raised.exception))
                self.assertNotIn(
                    "private", "".join(traceback.format_exception(raised.exception))
                )
                self.assertTrue(error.closed)

    def test_close_failure_does_not_replace_http_failure(self):
        error = self._error(b"not-json")
        original_close = error.close
        error.close = Mock(side_effect=OSError("private-close-error"))
        try:
            with self.assertRaises(HTTPResponseException):
                self._request(error)
        finally:
            original_close()

    def test_transport_failures_are_not_converted(self):
        for failure in (
            URLError("unreachable"),
            ConnectionError("disconnected"),
            TimeoutError("timeout"),
        ):
            with self.subTest(failure=type(failure).__name__):
                with self.assertRaises(type(failure)) as raised:
                    self._request(failure)
                self.assertIs(failure, raised.exception)

    def test_gravitino_errors_keep_mapping_and_unknown_fields(self):
        for code, expected in ((1011, UnauthorizedException), (1999, RESTException)):
            body = json.dumps(
                {
                    "code": code,
                    "type": "FutureException",
                    "message": "failure",
                    "stack": ["server stack"],
                    "future": True,
                }
            ).encode()
            with self.subTest(code=code):
                with self.assertRaises(expected) as raised:
                    self._request(self._error(body))
                self.assertNotIsInstance(raised.exception, HTTPResponseException)
                self.assertIn("failure\nserver stack", str(raised.exception))

    def test_oauth2_errors_keep_mapping_and_optional_description(self):
        for error, expected in (
            ("invalid_client", UnauthorizedException),
            ("invalid_grant", BadRequestException),
            ("future_error", RESTException),
        ):
            for description in (None, "failure"):
                body = {"error": error, "future": True}
                if description is not None:
                    body["error_description"] = description
                with self.subTest(error=error, description=description):
                    with self.assertRaises(expected) as raised:
                        self._request(
                            self._error(json.dumps(body).encode()), OAUTH_ERROR_HANDLER
                        )
                    self.assertNotIsInstance(raised.exception, HTTPResponseException)

    def test_internal_aliases_cannot_override_public_fields(self):
        for fields, delegate in (
            ({"code": 1011, "type": "UnauthorizedException"}, REST_ERROR_HANDLER),
            ({"error": "invalid_client"}, OAUTH_ERROR_HANDLER),
        ):
            fields.update(
                message="public message", error_description="public message", stack=None
            )
            for code in (1999, float("inf")):
                aliases = {
                    "_code": code,
                    "_type": "invalid_grant",
                    "_message": 123,
                    "_stack": [None],
                }
                for alias_first in (True, False):
                    body = (
                        {**aliases, **fields} if alias_first else {**fields, **aliases}
                    )
                    with self.subTest(
                        fields=fields, code=code, alias_first=alias_first
                    ):
                        handler = Mock(spec=ErrorHandler, wraps=delegate)
                        # A valid JSON exponent that decodes to infinity.
                        payload = (
                            json.dumps(body).encode().replace(b"Infinity", b"1e999")
                        )
                        error = self._error(payload)
                        with self.assertRaises(UnauthorizedException):
                            self._request(error, handler)
                        response = handler.handle.call_args.args[0]
                        self.assertEqual(fields.get("code"), response.code())
                        self.assertEqual(
                            fields.get("type", fields.get("error")), response.type()
                        )
                        self.assertEqual("public message", response.message())
                        self.assertIsNone(response.stack())
                        self.assertTrue(error.closed)

    def test_handler_exception_is_not_converted(self):
        body = (
            b'{"code":1999,"type":"FutureException","message":"failure","stack":null}'
        )
        for failure in (ValueError("custom failure"), RecursionError("custom failure")):
            with self.subTest(failure=type(failure).__name__):
                handler = Mock(spec=ErrorHandler)
                handler.handle.side_effect = failure
                with self.assertRaises(type(failure)) as raised:
                    self._request(self._error(body), handler)
                self.assertIs(failure, raised.exception)
                handler.handle.assert_called_once()

    def test_fallback_with_no_or_custom_handler(self):
        handler = Mock(spec=ErrorHandler)
        for value in (None, handler):
            with self.subTest(handler=value):
                with self.assertRaises(HTTPResponseException):
                    self._request(self._error(b""), value)
        handler.handle.assert_not_called()

    def test_safe_endpoints(self):
        for host, origin in (
            ("http://[::1]:8090", "http://[::1]:8090"),
            ("https://user:secret@example.com", "https://example.com"),
            ("https://example.com:invalid", "<unknown endpoint>"),
        ):
            with self.subTest(host=host):
                with self.assertRaises(HTTPResponseException) as raised:
                    self._request(self._error(b""), host=host)
                self.assertEqual(origin, raised.exception.endpoint)

    def test_redirect_is_not_followed(self):
        target_requests = []
        redirect_to = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):  # pylint: disable=redefined-builtin
                pass

            def _handle(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                if self.path == "/redirect":
                    self.send_response(302)
                    self.send_header("Location", redirect_to[0])
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.path == "/redirect-file":
                    self.send_response(302)
                    self.send_header("Location", "file:///private-location")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.path == "/not-modified":
                    self.send_response(304)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.path == "/landing":
                    target_requests.append(
                        (self.command, self.headers.get("Authorization"), body)
                    )
                payload = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = _handle
            do_POST = _handle

        target = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        source = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        redirect_to.append(f"http://127.0.0.1:{target.server_port}/landing")
        threads = [
            threading.Thread(target=server.serve_forever, daemon=True)
            for server in (target, source)
        ]
        for thread in threads:
            thread.start()
        try:
            env = {
                key: value
                for key, value in os.environ.items()
                if key.lower() not in {"http_proxy", "https_proxy", "all_proxy"}
            }
            env["no_proxy"] = "127.0.0.1"
            with patch.dict(os.environ, env, clear=True):
                client = HTTPClient(f"http://127.0.0.1:{source.server_port}")
                for method in ("post", "get"):
                    with self.subTest(method=method):
                        with self.assertRaises(HTTPResponseException) as raised:
                            getattr(client, method)(
                                "redirect",
                                headers={"Authorization": "Bearer private-token"},
                                **(
                                    {"data": b"private-body"}
                                    if method == "post"
                                    else {}
                                ),
                            )
                        self.assertEqual(302, raised.exception.status_code)
                        self.assertEqual(
                            method.upper(), raised.exception.request_method
                        )
                        self.assertEqual(
                            f"http://127.0.0.1:{source.server_port}",
                            raised.exception.endpoint,
                        )
                        self.assertIn("Redirects are disabled", str(raised.exception))
                        diagnostic = "".join(
                            traceback.format_exception(raised.exception)
                        )
                        self.assertNotIn("private-", diagnostic)
                        self.assertNotIn("HTTPError:", diagnostic)
                self.assertEqual([], target_requests)
                with self.assertRaises(HTTPResponseException) as raised:
                    client.get("not-modified")
                self.assertEqual(304, raised.exception.status_code)
                self.assertIn("Redirects are disabled", str(raised.exception))
                with self.assertRaises(HTTPResponseException) as raised:
                    client.get("redirect-file")
                self.assertEqual(302, raised.exception.status_code)
                diagnostic = "".join(traceback.format_exception(raised.exception))
                self.assertNotIn("private-location", diagnostic)
                self.assertNotIn("HTTPError:", diagnostic)
                self.assertTrue(client.get("read").json()["ok"])
        finally:
            for server in (source, target):
                server.shutdown()
                server.server_close()
            for thread in threads:
                thread.join(timeout=2)
