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

"""Observe accepted sockets, request isolation and cleanup over real HTTP/1.1."""

import ipaddress
import os
import socket
import ssl
import tempfile
import threading
import traceback
import unittest
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from http.client import IncompleteRead, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import URLError
from urllib.parse import urlsplit

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from gravitino import GravitinoClient, NameIdentifier
from gravitino.audit.caller_context import CallerContext, CallerContextHolder
from gravitino.exceptions.base import HTTPResponseException, UnauthorizedException
from gravitino.exceptions.handlers.oauth_error_handler import OAUTH_ERROR_HANDLER
from gravitino.exceptions.handlers.rest_error_handler import REST_ERROR_HANDLER
from gravitino.utils.http_client import HTTPClient

_POOL = {"gravitino_client_connection_pool_size": 1}


class _Server(ThreadingHTTPServer):
    redirect = None

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.accepted = 0
        self.requests = []
        self.started = threading.Event()
        self.release = threading.Event()
        self.disconnected = threading.Event()

    @property
    def origin(self):
        scheme = "https" if isinstance(self.socket, ssl.SSLSocket) else "http"
        return f"{scheme}://127.0.0.1:{self.server_port}"

    def get_request(self):
        connection, address = super().get_request()
        self.accepted += 1
        return connection, address


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    close_connection = True

    def finish(self):
        super().finish()
        self.server.disconnected.set()

    def log_message(self, format, *args):  # pylint: disable=redefined-builtin
        """Keep fixture requests out of test output."""

    def do_GET(self):  # pylint: disable=invalid-name
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.requests.append((self.path, self.headers, body))
        path = urlsplit(self.path).path
        if path == "/drop":
            self.close_connection = True
            return
        status, payload = {
            "/denied": (
                401,
                b'{"code":1011,"type":"UnauthorizedException","message":"denied"}',
            ),
            "/oauth": (401, b'{"error":"invalid_client"}'),
            "/empty": (502, b""),
            "/bad": (502, b"private-response"),
            "/truncated": (502, b"private-response"),
            "/partial": (200, b"private-response"),
            "/redirect": (307, b"private-response"),
            "/api/metalakes/missing": (502, b""),
            "/api/metalakes/ml": (
                200,
                b'{"code":0,"metalake":{"name":"ml","audit":{}}}',
            ),
            "/api/metalakes/ml/catalogs/fs": (
                200,
                b'{"code":0,"catalog":{"name":"fs","type":"fileset","provider":"fileset",'
                b'"comment":"","properties":{},"audit":{}}}',
            ),
        }.get(path, (200, b'{"ok":true}'))
        if path.endswith("/location"):
            if "fail" in self.path:
                status, payload = 502, b""
            else:
                payload = b'{"code":0,"fileLocation":"file:/test"}'
        self.send_response(status)
        if path == "/redirect":
            self.send_header("Location", self.server.redirect)
        if path in ("/partial", "/truncated", "/retire"):
            self.close_connection = True
        length = 100 if path in ("/partial", "/truncated") else len(payload)
        self.send_header("Content-Length", str(length))
        self.send_header("Set-Cookie", "private-cookie=1")
        self.end_headers()
        if path == "/hold":
            self.server.started.set()
            self.server.release.wait(5)
        self.wfile.write(payload)

    do_POST = do_GET


def _tls_context(folder):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "127.0.0.1")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
            ),
            False,
        )
        .sign(key, hashes.SHA256())
    )
    pem = serialization.Encoding.PEM
    ca = Path(folder) / "server.pem"
    ca.write_bytes(cert.public_bytes(pem))
    private = Path(folder) / "server.key"
    private.write_bytes(
        key.private_bytes(
            pem, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(ca, private)
    return context, str(ca)


class TestHTTPClientPool(unittest.TestCase):
    def setUp(self):
        bypass = patch.dict(os.environ, {"no_proxy": "127.0.0.1,localhost"})
        bypass.start()
        self.addCleanup(bypass.stop)
        self.server = self._start()
        self.client = self._client()

    def _start(self, context=None):
        server = _Server()
        if context:
            server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.addCleanup(server.release.set)
        return server

    def _client(self, origin=None, **kwargs):
        client = HTTPClient(origin or self.server.origin, client_config=_POOL, **kwargs)
        self.addCleanup(client.close)
        return client

    def test_failed_construction_closes_the_socket(self):
        provider = Mock()
        provider.get_token_data.return_value = b"Bearer token"
        with self.assertRaises(HTTPResponseException):
            GravitinoClient(
                self.server.origin,
                "missing",
                check_version=False,
                client_config=_POOL,
                auth_data_provider=provider,
            )
        provider.close.assert_called_once()
        self.assertTrue(self.server.disconnected.wait(2))

    def test_reuse_and_server_retirement(self):
        legacy = HTTPClient(self.server.origin)
        self.addCleanup(legacy.close)
        baseline = [legacy.get("read").json() for _ in range(4)]
        self.assertEqual(4, self.server.accepted)
        self.assertEqual(baseline, [self.client.get("read").json() for _ in range(4)])
        self.assertEqual(5, self.server.accepted)
        self.server.disconnected.clear()
        self.client.get("retire")
        self.assertTrue(self.server.disconnected.wait(2))
        self.assertEqual({"ok": True}, self.client.get("read").json())
        self.assertEqual(6, self.server.accepted)

    def test_one_slot_wait_expiration_and_recovery(self):
        with ThreadPoolExecutor(max_workers=2) as executor:
            held = executor.submit(self.client.get, "hold")
            self.assertTrue(self.server.started.wait(2))
            try:
                with self.assertRaisesRegex(TimeoutError, "waiting"):
                    self.client.get("expired", timeout=0.1)
                waiting = executor.submit(self.client.get, "waiting", timeout=2)
                done, _ = wait([waiting], timeout=0.05)
                self.assertFalse(done)
                self.assertEqual(1, len(self.server.requests))
            finally:
                self.server.release.set()
            self.assertEqual(held.result(3).json(), waiting.result(3).json())
        self.assertEqual(1, self.server.accepted)
        self.assertEqual(["/hold", "/waiting"], [r[0] for r in self.server.requests])

    def test_configured_capacity_allows_two_overlapping_requests(self):
        client = HTTPClient(
            self.server.origin,
            client_config={"gravitino_client_connection_pool_size": 2},
        )
        self.addCleanup(client.close)
        with ThreadPoolExecutor(max_workers=1) as executor:
            held = executor.submit(client.get, "hold")
            self.assertTrue(self.server.started.wait(2))
            try:
                self.assertTrue(client.get("read", timeout=1).json()["ok"])
                self.assertEqual(2, self.server.accepted)
            finally:
                self.server.release.set()
            self.assertTrue(held.result(3).json()["ok"])

    def test_close_while_reading_and_client_isolation(self):
        with ThreadPoolExecutor(max_workers=1) as executor:
            held = executor.submit(self.client.get, "hold")
            self.assertTrue(self.server.started.wait(2))
            try:
                self.client.close()
                with self.assertRaisesRegex(RuntimeError, "closed"):
                    self.client.get("forbidden")
            finally:
                self.server.release.set()
            self.assertTrue(held.result(3).json()["ok"])
        self.assertTrue(self.server.disconnected.wait(2))
        self.server.disconnected.clear()
        other = self._client()
        self.assertTrue(other.get("independent").json()["ok"])
        other.close()
        self.assertTrue(self.server.disconnected.wait(2))
        self.assertEqual(2, self.server.accepted)

    def test_request_bodies_and_encoded_url(self):
        value = Mock()
        value.to_dict.return_value = {"scope": "a b"}
        value.to_json.return_value = '{"name":"café"}'
        self.client.post(
            "raw", data=b"raw", headers={"Content-Type": "application/yaml"}
        )
        self.client.post_form("form", data=value)
        self.client.post("json", json=value)
        result = self.client.get("a%2Fb", params={"q": "a b", "x": None})
        self.assertEqual(self.server.origin + "/a%2Fb?q=a+b", result.url)
        self.assertEqual("/a%2Fb?q=a+b", self.server.requests[-1][0])
        self.assertEqual(
            [
                (b"raw", "application/yaml"),
                (b"scope=a+b", "application/x-www-form-urlencoded"),
                (value.to_json().encode(), "application/json"),
                (b"", "application/json"),
            ],
            [
                (body, headers["Content-Type"])
                for _, headers, body in self.server.requests
            ],
        )
        self.assertEqual(1, self.server.accepted)

    def test_borrowed_fileset_context_and_authentication(self):
        provider = Mock()
        provider.get_token_data.side_effect = [f"Bearer {i}".encode() for i in range(4)]
        owner = GravitinoClient(
            self.server.origin,
            "ml",
            check_version=False,
            client_config=_POOL,
            auth_data_provider=provider,
        )
        self.addCleanup(owner.close)
        catalog = owner.load_catalog("fs").as_fileset_catalog()
        ident = NameIdentifier.of("schema", "fileset")
        CallerContextHolder.set(CallerContext({"FilesetDataOperation": "RENAME"}))
        with self.assertRaises(HTTPResponseException):
            catalog.get_file_location(ident, "/fail")
        self.assertEqual("file:/test", catalog.get_file_location(ident, "/test"))
        headers = [r[1] for r in self.server.requests]
        self.assertEqual("RENAME", headers[2]["FilesetDataOperation"])
        self.assertNotIn("FilesetDataOperation", headers[3])
        for i, header in enumerate(headers):
            self.assertEqual(f"Bearer {i}", header["Authorization"])
            self.assertNotIn("Cookie", header)
        owner.close()
        with self.assertRaisesRegex(RuntimeError, "closed"):
            catalog.get_file_location(ident, "/after-close")
        self.assertEqual(4, provider.get_token_data.call_count)
        self.assertEqual(1, self.server.accepted)
        self.assertTrue(self.server.disconnected.wait(2))

    def test_errors_release_capacity_without_replaying_writes(self):
        for path, handler in (
            ("denied", REST_ERROR_HANDLER),
            ("oauth", OAUTH_ERROR_HANDLER),
        ):
            with self.assertRaises(UnauthorizedException):
                self.client.get(path, error_handler=handler)
        self.assertEqual(1, self.server.accepted)
        for path in ("empty", "bad", "truncated"):
            with self.assertRaises(HTTPResponseException) as raised:
                self.client.get(path, params={"key": "private-url"}, timeout=1)
            self.assertEqual(502, raised.exception.status_code)
            self.assertNotIn(
                "private-", "".join(traceback.format_exception(raised.exception))
            )
            self.assertTrue(self.client.get("read", timeout=1).json()["ok"])
        with self.assertRaises(IncompleteRead):
            self.client.get("partial")
        with self.assertRaises(RemoteDisconnected):
            self.client.post("drop", data=b"private-body")
        self.assertEqual(1, sum(path == "/drop" for path, _, _ in self.server.requests))
        self.assertTrue(self.client.get("read", timeout=1).json()["ok"])

    def test_redirect_is_terminal(self):
        target = self._start()
        self.server.redirect = target.origin + "/private-location"
        with self.assertRaises(HTTPResponseException) as raised:
            self.client.post(
                "redirect",
                data=b"private-body",
                headers={"Authorization": "private-token"},
            )
        error = raised.exception
        self.assertEqual(
            (307, "POST", self.server.origin),
            (error.status_code, error.request_method, error.endpoint),
        )
        self.assertNotIn("private-", "".join(traceback.format_exception(error)))
        self.assertFalse(target.requests)
        self.assertTrue(self.client.get("read", timeout=1).json()["ok"])

    def test_proxy_selection_bypass_and_failure(self):
        proxy = self._start()
        address = proxy.origin.replace("://", "://user:private-proxy@")
        with patch.dict(os.environ, {"http_proxy": address, "no_proxy": "example.org"}):
            self._client().get("proxied")
            self.assertFalse(self.server.requests)
            path, headers, _ = proxy.requests[0]
            self.assertEqual(self.server.origin + "/proxied", path)
            self.assertEqual(urlsplit(self.server.origin).netloc, headers["Host"])
            self.assertTrue(headers["Proxy-Authorization"].startswith("Basic "))
            with patch.dict(os.environ, {"no_proxy": "127.0.0.1"}):
                self._client().get("direct")
                self.assertNotIn("Proxy-Authorization", self.server.requests[0][1])
            with patch.dict(os.environ, {"http_proxy": "socks5://private-proxy"}):
                with self.assertRaises(URLError):
                    self._client().get("forbidden")
            with patch.dict(os.environ, {"http_proxy": self._offline_origin()}):
                with self.assertRaises(URLError):
                    self._client().get("forbidden", timeout=1)
        self.assertEqual(1, len(self.server.requests))

    @staticmethod
    def _offline_origin():
        # A bound but unlistened socket can time out on macOS. Close it first.
        with socket.socket() as offline:
            offline.bind(("127.0.0.1", 0))
            return f"http://127.0.0.1:{offline.getsockname()[1]}"

    def test_refused_and_read_timeout(self):
        with self.assertRaises(URLError) as raised:
            self._client(self._offline_origin()).get("read", timeout=1)
        self.assertIsInstance(raised.exception.reason, ConnectionRefusedError)
        with self.assertRaisesRegex(TimeoutError, "response"):
            self.client.get("hold", timeout=0.1)
        self.server.release.set()
        self.assertTrue(self.client.get("read", timeout=1).json()["ok"])

    def test_tls_verifies_chain_and_hostname(self):
        with tempfile.TemporaryDirectory() as folder:
            context, ca = _tls_context(folder)
            server = self._start(context)
            with self.assertRaises(URLError):
                self._client(server.origin).get("untrusted")
            with patch.dict(os.environ, {"SSL_CERT_FILE": ca}):
                client = self._client(server.origin)
                self.assertTrue(client.get("read").json()["ok"])
                self.assertTrue(client.get("read").json()["ok"])
                with self.assertRaises(URLError):
                    self._client(server.origin.replace("127.0.0.1", "localhost")).get(
                        "mismatch"
                    )
            self.assertEqual(1, server.accepted)
            self.assertEqual(2, len(server.requests))
