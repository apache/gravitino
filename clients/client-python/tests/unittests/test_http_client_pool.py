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

"""Configuration and failure contracts of the optional HTTP transport."""

import socket
import traceback
import unittest
from http.client import RemoteDisconnected
from unittest.mock import Mock, patch
from urllib.error import URLError

import urllib3
from urllib3 import exceptions as errors

from gravitino.utils.http_client import HTTPClient

_SIZE = "gravitino_client_connection_pool_size"
_TIMEOUT = "gravitino_client_request_timeout"
_HOST = "http://localhost:8090"


class TestHTTPClientPool(unittest.TestCase):
    def setUp(self):
        bypass = patch("gravitino.utils._http_pool.getproxies", return_value={})
        bypass.start()
        self.addCleanup(bypass.stop)

    def test_capacity_must_be_a_positive_integer(self):
        for value in (None, True, False, 0, -1, 1.2, "1.2", "bad", ""):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, _SIZE):
                HTTPClient(_HOST, client_config={_SIZE: value})

    @patch("gravitino.utils.http_client.import_module", side_effect=ImportError)
    def test_dependency_required_only_on_opt_in(self, load):
        HTTPClient(_HOST).close()
        load.assert_not_called()
        with self.assertRaisesRegex(ImportError, r"apache-gravitino\[http\]"):
            HTTPClient(_HOST, client_config={_SIZE: 1})

    @patch("gravitino.utils.http_client.build_opener")
    def test_zero_timeout_legacy_only(self, build_opener):
        HTTPClient(_HOST, client_config={_TIMEOUT: 0}).get("api")
        self.assertEqual(0, build_opener.return_value.open.call_args.kwargs["timeout"])
        with self.assertRaisesRegex(ValueError, "positive finite"):
            HTTPClient(_HOST, client_config={_SIZE: 1, _TIMEOUT: 0})

    def test_unrelated_urllib3_version_is_not_used(self):
        for version in ("2.8.0", "3.0.0"):
            with (
                self.subTest(version=version),
                patch.object(urllib3, "__version__", version),
            ):
                HTTPClient(_HOST).close()
                with self.assertRaisesRegex(ImportError, r"apache-gravitino\[http\]"):
                    HTTPClient(_HOST, client_config={_SIZE: 1})

    @patch.object(urllib3.HTTPConnectionPool, "urlopen")
    def test_wait_and_io_share_effective_timeout(self, send):
        client = HTTPClient(_HOST, client_config={_SIZE: "2", _TIMEOUT: 7})
        self.addCleanup(client.close)
        for value in (-1, True, False, float("inf"), float("nan"), "1"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                client.get("api", timeout=value)
        send.assert_not_called()
        send.return_value.status = 200
        for value, expected in ((None, 7), (0, 7), (0.5, 0.5)):
            client.get("api", timeout=value)
            self.assertEqual(expected, send.call_args.kwargs["pool_timeout"])
            self.assertEqual(expected, send.call_args.kwargs["timeout"])

    @patch.object(urllib3.HTTPConnectionPool, "urlopen")
    def test_close_during_authentication_prevents_dispatch(self, send):
        provider = Mock()
        client = HTTPClient(
            _HOST, auth_data_provider=provider, client_config={_SIZE: 1}
        )

        def token():
            client.close()
            return b"token"

        provider.get_token_data.side_effect = token
        with self.assertRaisesRegex(RuntimeError, "closed"):
            client.get("api")
        send.assert_not_called()

    @patch.object(urllib3.HTTPConnectionPool, "urlopen")
    def test_safe_transport_errors(self, send):
        client = HTTPClient(_HOST, client_config={_SIZE: 1})
        self.addCleanup(client.close)
        private = "private-data"
        for error, expected, reason in (
            (
                errors.NameResolutionError(private, None, socket.gaierror(private)),
                URLError,
                socket.gaierror,
            ),
            (errors.ConnectTimeoutError(private), URLError, TimeoutError),
            (errors.ProxyError(private, OSError(private)), URLError, str),
            (errors.SSLError(private), URLError, str),
            (errors.ReadTimeoutError(None, private, private), TimeoutError, None),
            (
                errors.ProtocolError(private, RemoteDisconnected(private)),
                RemoteDisconnected,
                None,
            ),
            (
                errors.ProtocolError(private, ConnectionResetError(private)),
                ConnectionResetError,
                None,
            ),
            (errors.ProtocolError(private), ConnectionError, None),
        ):
            with self.subTest(error=type(error), expected=expected):
                send.side_effect = error
                with self.assertRaises(expected) as raised:
                    client.get(private)
                if expected is ConnectionResetError:
                    self.assertNotIsInstance(raised.exception, RemoteDisconnected)
                if reason is not None:
                    self.assertIsInstance(raised.exception.reason, reason)
                self.assertNotIn(
                    private, "".join(traceback.format_exception(raised.exception))
                )
