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
import socket
import ssl
import unittest
from http.client import IncompleteRead, RemoteDisconnected
from io import BytesIO
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

from gravitino import GravitinoAdminClient
from gravitino.exceptions.base import (
    ConnectionFailedException,
    ForbiddenException,
    HTTPResponseException,
    OptimisticLockException,
    RESTException,
    ServiceUnavailableException,
)
from gravitino.exceptions.handlers.error_handler import ErrorHandler
from gravitino.exceptions.handlers.rest_error_handler import REST_ERROR_HANDLER
from gravitino.utils.http_client import HTTPClient


def _error(status, code=None, hint=None, body=b""):
    headers = {"Retry-After": hint} if hint is not None else {}
    if code is not None:
        body = json.dumps(
            {"code": code, "type": "Error", "message": "failure"}
        ).encode()
    return HTTPError("http://host", status, "failure", headers, BytesIO(body))


class TestHTTPClientRetries(unittest.TestCase):
    def setUp(self):
        self.now = 0
        self.open = self._patch("build_opener").return_value.open
        self._patch("monotonic").side_effect = lambda: self.now
        self._patch("time").return_value = 0
        self.jitter = self._patch("uniform")
        self.jitter.return_value = 0.05
        self.sleep = self._patch("sleep")
        self.sleep.side_effect = self._advance

    def _patch(self, name):
        patcher = patch(f"gravitino.utils.http_client.{name}")
        self.addCleanup(patcher.stop)
        return patcher.start()

    def _advance(self, seconds):
        self.now += seconds

    def _timed(self, events):
        """Advance the clock before each mock call returns or raises."""
        for seconds, outcome in events:
            self._advance(seconds)
            yield outcome

    @staticmethod
    def _client(attempts=2, auth=None, **settings):
        return HTTPClient(
            "http://host",
            client_config={"gravitino_client_max_attempts": attempts, **settings},
            auth_data_provider=auth,
        )

    @staticmethod
    def _read(client, **kwargs):
        return client.get(
            "metadata", retry_safe=True, error_handler=REST_ERROR_HANDLER, **kwargs
        )

    def _assert_no_retry(self, failure, expected):
        self.open.reset_mock()
        self.sleep.reset_mock()
        self.open.side_effect = [failure, AssertionError("Unexpected retry")]
        with self.assertRaises(expected) as raised:
            self._read(self._client())
        self.open.assert_called_once()
        self.sleep.assert_not_called()
        self.assertIs(type(raised.exception), expected)
        return raised.exception

    def test_only_service_unavailable_pair_retries_structured_errors(self):
        for status, code, exception in (
            (502, 1007, ConnectionFailedException),
            (503, 1008, ForbiddenException),
            (429, 1012, OptimisticLockException),
            (503, 1999, RESTException),
            (401, 1013, ServiceUnavailableException),
            (504, 1013, ServiceUnavailableException),
        ):
            with self.subTest(status=status, code=code):
                self._assert_no_retry(_error(status, code, "1"), exception)

    def test_terminal_status_and_oauth_error_ignore_hints(self):
        for status in (401, 403, 404, 500, 302):
            with self.subTest(status=status):
                error = _error(status, hint="1")
                failure = self._assert_no_retry(error, HTTPResponseException)
                self.assertEqual(status, failure.status_code)
        oauth = _error(503, hint="1", body=b'{"error":"invalid_client"}')
        self._assert_no_retry(oauth, RESTException)

    def test_only_final_error_reaches_handler(self):
        handler = Mock(spec=ErrorHandler, wraps=REST_ERROR_HANDLER)
        first = _error(503, 1013)
        self.open.side_effect = [first, _error(503, 1013)]
        with self.assertRaises(ServiceUnavailableException):
            self._client().get("read", retry_safe=True, error_handler=handler)
        handler.handle.assert_called_once()
        self.assertTrue(first.closed)
        self.open.side_effect = [_error(429), _error(504, body=b"private")]
        with self.assertRaises(HTTPResponseException) as raised:
            self._client().get("read", retry_safe=True, error_handler=handler)
        self.assertEqual(504, raised.exception.status_code)
        self.assertNotIn("private", str(raised.exception))
        handler.handle.assert_called_once()

    def test_transport_failure_classification_and_last_error(self):
        for failure in (
            URLError(socket.gaierror()),
            URLError(ssl.SSLCertVerificationError()),
            URLError("timeout"),
            ConnectionError(),
            RemoteDisconnected(),
            IncompleteRead(b"partial"),
        ):
            with self.subTest(failure=failure):
                raised = self._assert_no_retry(failure, type(failure))
                self.assertIs(raised, failure)
        last = URLError(TimeoutError())
        self.open.side_effect = [URLError(ConnectionRefusedError()), last]
        with self.assertRaises(URLError) as raised:
            self._read(self._client())
        self.assertIs(last, raised.exception)

    def test_proxy_failure_is_terminal(self):
        def fail_proxy(request, timeout):
            request.set_proxy("proxy", "http")
            raise URLError(ConnectionRefusedError())

        self.open.side_effect = fail_proxy
        with self.assertRaises(URLError):
            self._read(self._client())
        self.open.assert_called_once()

    def test_proxied_response_read_timeout_retries(self):
        first = Mock()
        first.read.side_effect = TimeoutError
        second = Mock()
        second.read.return_value = b"recovered"
        responses = iter((first, second))

        def open_via_proxy(request, timeout):
            request.set_proxy("proxy", "http")
            return next(responses)

        self.open.side_effect = open_via_proxy
        self.assertEqual(b"recovered", self._read(self._client()).body)
        first.close.assert_called_once()
        self.assertEqual(2, self.open.call_count)

    def test_connection_reset_then_success(self):
        self.open.side_effect = [ConnectionResetError(), Mock()]
        self._read(self._client())
        self.assertEqual(2, self.open.call_count)

    def test_invalid_success_payload_is_not_retried(self):
        client = GravitinoAdminClient(
            "http://host",
            check_version=False,
            client_config={"gravitino_client_max_attempts": 2},
        )
        self.addCleanup(client.close)
        self.open.return_value.read.return_value = b"invalid"
        with self.assertRaises(ValueError):
            client.get_server_version()
        self.open.assert_called_once()

    def test_invalid_override_rejected_before_authentication(self):
        auth = Mock()
        for timeout in (-1, float("inf"), float("nan")):
            with self.subTest(timeout=timeout), self.assertRaises(ValueError):
                self._read(self._client(auth=auth), timeout=timeout)
        auth.get_token_data.assert_not_called()
        self.open.assert_not_called()

    def test_default_budget_follows_effective_timeout(self):
        self.open.side_effect = self._timed([(2, TimeoutError())])
        with self.assertRaises(TimeoutError):
            self._read(self._client(), timeout=2)
        self.assertEqual(2, self.open.call_args.kwargs["timeout"])
        self.sleep.assert_not_called()

    def test_budget_charges_auth_requests_and_backoff(self):
        auth = Mock()
        auth.get_token_data.side_effect = self._timed([(0.5, b"token")] * 3)
        self.open.side_effect = self._timed(
            [(10, _error(503, hint="1")), (10, _error(503, hint="1")), (0, Mock())]
        )
        self._read(self._client("3", auth, gravitino_client_retry_timeout="25"))
        timeouts = [call.kwargs["timeout"] for call in self.open.call_args_list]
        self.assertEqual([10, 10, 1.5], timeouts)

    def test_retry_after_seconds_dates_and_invalid_values(self):
        for hint, expected in (
            ("2", 2),
            ("Thu, 01 Jan 1970 00:00:03 GMT", 3),
            ("Thursday, 01-Jan-70 00:00:03 GMT", 3),
            ("Thu Jan  1 00:00:03 1970", 3),
            ("Wed, 31 Dec 1969 23:59:59 GMT", 0.05),
            ("Foo, 01 Jan 1970 00:00:03 GMT", 0.05),
            ("Funday, 01-Jan-70 00:00:03 GMT", 0.05),
            ("Foo Jan  1 00:00:03 1970", 0.05),
            ("Thu, 01 Jan 1970 00:00:03 INVALID", 0.05),
            ("Thu, 01 Jan 1970 00:00:03 GMT broken", 0.05),
            ("Thu, 32 Jan 1970 00:00:03 GMT", 0.05),
            ("invalid", 0.05),
            ("0.5", 0.05),
            ("-1", 0.05),
        ):
            with self.subTest(hint=hint):
                self.sleep.reset_mock()
                self.open.side_effect = [_error(429, hint=hint), Mock()]
                self._read(self._client())
                self.sleep.assert_called_once_with(expected)

    def test_exponential_backoff_is_capped_and_resets_for_each_read(self):
        client = self._client(8)
        self.jitter.side_effect = lambda low, high: high
        self.open.side_effect = [TimeoutError()] * 7 + [Mock(), TimeoutError(), Mock()]
        self._read(client)
        self._read(client)
        self.assertEqual(
            [0.1, 0.2, 0.4, 0.8, 1.6, 2, 2, 0.1],
            [call.args[0] for call in self.sleep.call_args_list],
        )

    def test_no_wait_if_delay_exhausts_budget(self):
        for hint in ("10", "11", "9" * 5000):
            with self.subTest(hint=hint):
                self._assert_no_retry(
                    _error(503, 1013, hint), ServiceUnavailableException
                )

    def test_oversleep_keeps_failure_without_new_authentication(self):
        auth = Mock()
        auth.get_token_data.return_value = b"token"
        self.open.side_effect = [_error(503, 1013)]
        self.sleep.side_effect = lambda delay: self._advance(10)
        with self.assertRaises(ServiceUnavailableException):
            self._read(self._client(auth=auth))
        auth.get_token_data.assert_called_once()
        self.open.assert_called_once()

    def test_authentication_failure_ends_operation(self):
        auth = Mock()
        failure = TimeoutError("provider timeout")
        auth.get_token_data.side_effect = [b"first", failure]
        self.open.side_effect = [_error(503)]
        with self.assertRaises(TimeoutError) as raised:
            self._read(self._client(3, auth))
        self.assertIs(failure, raised.exception)
        self.open.assert_called_once()

    def test_budget_expires_during_authentication(self):
        for tokens, expected, sends in (
            ([(10, b"first")], TimeoutError, 0),
            ([(0, b"first"), (10, b"second")], ServiceUnavailableException, 1),
        ):
            with self.subTest(expired_on_attempt=len(tokens)):
                auth = Mock()
                auth.get_token_data.side_effect = self._timed(tokens)
                self.open.reset_mock()
                replies = [_error(503, 1013)] if sends else []
                self.open.side_effect = [
                    *replies,
                    AssertionError("Request after expiry"),
                ]
                with self.assertRaises(expected):
                    self._read(self._client(auth=auth))
                self.assertEqual(len(tokens), auth.get_token_data.call_count)
                self.assertEqual(sends, self.open.call_count)

    def test_response_read_timeout_refreshes_auth_and_preserves_target(self):
        auth = Mock()
        auth.get_token_data.side_effect = [b"first", b"second"]
        first = Mock()
        first.read.side_effect = TimeoutError
        self.open.side_effect = [first, Mock()]
        self._read(self._client(auth=auth), params={"name": "a/b"}, headers={"X": "x"})
        first.close.assert_called_once()
        requests = [call.args[0] for call in self.open.call_args_list]
        self.assertEqual(
            ["first", "second"], [r.get_header("Authorization") for r in requests]
        )
        for request in requests:
            self.assertEqual("http://host/metadata?name=a%2Fb", request.full_url)
            self.assertEqual("x", request.get_header("X"))

    def test_late_completion_returns_success(self):
        self.open.return_value.read.side_effect = self._timed([(11, b"late")])
        self.assertEqual(b"late", self._read(self._client()).body)
        self.open.assert_called_once()

    def test_late_failure_keeps_domain_error(self):
        self.open.side_effect = self._timed([(11, _error(503, 1013))])
        with self.assertRaises(ServiceUnavailableException):
            self._read(self._client())
        self.open.assert_called_once()
        self.sleep.assert_not_called()

    def test_unmarked_operations_are_never_retried(self):
        client = self._client()
        for method in ("get", "post", "put", "patch", "delete", "post_form"):
            with self.subTest(method=method):
                self.open.side_effect = [_error(503, hint="1")]
                with self.assertRaises(HTTPResponseException):
                    getattr(client, method)("operation")
        self.sleep.assert_not_called()
