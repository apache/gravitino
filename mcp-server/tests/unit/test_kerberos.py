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

"""Tests for the Kerberos (SPNEGO/Negotiate) service-identity hook.

``gssapi`` needs a KDC, so these tests substitute a fake module on
``mcp_server.core.kerberos``; only the header contract and credential
lifecycle are asserted here, not the Kerberos protocol itself.
"""

# pylint: disable=protected-access

import asyncio
import base64
import hashlib
import sys
import tempfile
import threading
import unittest
from unittest import mock

import httpx
from fastmcp import Client

from mcp_server.client.factory import RESTClientFactory
from mcp_server.client.plain.plain_rest_client_operation import (
    PlainRESTClientOperation,
    _GravitinoAsyncClient,
)
from mcp_server.core import kerberos as kerberos_module
from mcp_server.core.context import (
    GravitinoContext,
    _service_auth,
    service_fallback_authorization,
    service_fallback_principal,
)
from mcp_server.core.kerberos import (
    KerberosAuth,
    KerberosAuthenticationError,
    KerberosUnavailable,
)
from mcp_server.core.setting import Setting
from mcp_server.main import _parse_args, do_main
from mcp_server.server import GravitinoMCPServer, _get_principal_from_request

PRINCIPAL = "hadoop/host@EXAMPLE.COM"
SPN = "HTTP/gravitino.example@EXAMPLE.COM"


class _FakeName:
    def __init__(self, name, name_type=None):
        self.name = name
        self.name_type = name_type


class _FakeCredentials:
    def __init__(self, usage="", name=None, store=None):
        self.usage = usage
        self.name = name
        self.store = dict(store or {})


class _FakeGSSAPI:
    """Minimal stand-in for the parts of ``gssapi`` the hook touches."""

    class NameType:
        kerberos_principal = "krb5-principal"

    class MechType:
        kerberos = "krb5-mech"

    class exceptions:  # pylint: disable=invalid-name
        class GSSError(Exception):
            pass

    def __init__(self):
        self.credentials = []
        self.tokens = 0
        # Number of upcoming step() calls that fail as an expired TGT would.
        self.fail_steps = 0

    def Name(self, name, name_type=None):  # pylint: disable=invalid-name
        return _FakeName(name, name_type)

    def Credentials(  # pylint: disable=invalid-name
        self, usage="", name=None, store=None
    ):
        creds = _FakeCredentials(usage, name, store)
        self.credentials.append(creds)
        return creds

    def SecurityContext(  # pylint: disable=invalid-name
        self, name=None, creds=None, mech=None
    ):
        return _FakeSecurityContext(self, name, creds, mech)


class _FakeSecurityContext:
    def __init__(self, module, name, creds, mech):
        self._module = module
        self.name = name
        self.creds = creds
        self.mech = mech

    def step(self, token):
        if self._module.fail_steps:
            self._module.fail_steps -= 1
            raise _FakeGSSAPI.exceptions.GSSError("expired TGT")
        self._module.tokens += 1
        return f"token-{self._module.tokens}".encode("ascii")


def _token_of(request: httpx.Request) -> str:
    scheme, credential = request.headers["Authorization"].split(" ", 1)
    if scheme != "Negotiate":
        raise AssertionError(f"unexpected scheme {scheme}")
    return base64.b64decode(credential).decode("ascii")


class _StreamingSyncTransport(httpx.BaseTransport):
    """Consume ``request.stream`` directly without buffering via ``read()``."""

    def __init__(self, statuses: list[int]):
        self._statuses = list(statuses)
        self.bodies: list[bytes] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.bodies.append(b"".join(request.stream))
        return httpx.Response(self._statuses.pop(0), request=request)


class _StreamingAsyncTransport(httpx.AsyncBaseTransport):
    """Consume ``request.stream`` directly without buffering via ``aread()``."""

    def __init__(self, statuses: list[int]):
        self._statuses = list(statuses)
        self.bodies: list[bytes] = []

    async def handle_async_request(
        self, request: httpx.Request
    ) -> httpx.Response:
        chunks = []
        async for chunk in request.stream:
            chunks.append(chunk)
        self.bodies.append(b"".join(chunks))
        return httpx.Response(self._statuses.pop(0), request=request)


class _KerberosTestCase(unittest.TestCase):
    def setUp(self):
        self.fake = _FakeGSSAPI()
        patcher = mock.patch.object(kerberos_module, "gssapi", self.fake)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _auth(self, **kwargs) -> KerberosAuth:
        values = {"principal": PRINCIPAL, "spn": SPN}
        values.update(kwargs)
        return KerberosAuth(**values)

    def _get(self, auth, handler, url="http://gravitino.example/api"):
        client = httpx.Client(transport=httpx.MockTransport(handler), auth=auth)
        self.addCleanup(client.close)
        return client.get(url)

    async def _aget(self, auth, handler, url="http://gravitino.example/api"):
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler), auth=auth
        ) as client:
            return await client.get(url)


class TestKerberosAuth(_KerberosTestCase):
    def test_attaches_negotiate_header(self):
        seen = []

        def handler(request):
            seen.append(_token_of(request))
            return httpx.Response(200)

        response = self._get(self._auth(), handler)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(seen, ["token-1"])

    def test_ticket_is_fresh_per_request(self):
        seen = []

        def handler(request):
            seen.append(_token_of(request))
            return httpx.Response(200)

        auth = self._auth()
        self._get(auth, handler)
        self._get(auth, handler)

        # One initiator credential, but a new AP-REQ for every request.
        self.assertEqual(seen, ["token-1", "token-2"])
        self.assertEqual(len(self.fake.credentials), 1)

    def test_retries_once_after_401(self):
        seen = []
        statuses = [401, 200]

        def handler(request):
            seen.append(_token_of(request))
            return httpx.Response(statuses.pop(0))

        response = self._get(self._auth(), handler)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(seen, ["token-1", "token-2"])
        # A rejected credential is rebuilt from the keytab, not reused.
        self.assertEqual(len(self.fake.credentials), 2)

    def test_stops_after_second_401(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(401)

        response = self._get(self._auth(), handler)

        self.assertEqual(response.status_code, 401)
        self.assertEqual(len(calls), 2)

    def test_reacquires_credentials_after_gss_error(self):
        self.fake.fail_steps = 1
        seen = []

        def handler(request):
            seen.append(_token_of(request))
            return httpx.Response(200)

        response = self._get(self._auth(), handler)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(seen, ["token-1"])
        self.assertEqual(len(self.fake.credentials), 2)

    def test_validate_acquires_credentials_once(self):
        auth = self._auth()

        auth.validate()
        auth.validate()

        self.assertEqual(len(self.fake.credentials), 1)

    def test_validate_without_gssapi(self):
        with mock.patch.object(kerberos_module, "gssapi", None):
            with self.assertRaises(KerberosUnavailable) as ctx:
                self._auth().validate()

        self.assertIn("gssapi", str(ctx.exception))

    def test_unsupported_credential_store_raises_kerberos_unavailable(self):
        original = NotImplementedError(
            "Your GSSAPI implementation does not have support for "
            "manipulating credential stores"
        )
        auth = self._auth(keytab="/etc/krb5.keytab")

        with mock.patch.object(self.fake, "Credentials", side_effect=original):
            with self.assertRaises(KerberosUnavailable) as ctx:
                auth.validate()

        self.assertIs(ctx.exception.__cause__, original)
        self.assertIn("credential store", str(ctx.exception))

    def test_request_fails_readably_without_gssapi(self):
        auth = self._auth()

        with mock.patch.object(kerberos_module, "gssapi", None):
            with self.assertRaises(KerberosUnavailable):
                self._get(auth, lambda request: httpx.Response(200))

    def test_keytab_and_ccache_reach_the_credential_store(self):
        auth = self._auth(keytab="/etc/krb5.keytab", ccache="/tmp/krb5cc")

        auth.validate()

        self.assertEqual(
            self.fake.credentials[0].store,
            {"client_keytab": "/etc/krb5.keytab", "ccache": "/tmp/krb5cc"},
        )

    def test_step_runs_concurrently_without_holding_credential_lock(self):
        auth = self._auth()
        auth.validate()
        barrier = threading.Barrier(2, timeout=2.0)
        original_step = _FakeSecurityContext.step

        def concurrent_step(ctx_self, token):
            barrier.wait()
            return original_step(ctx_self, token)

        results = []
        errors = []

        def worker():
            try:
                results.append(auth._authorization())
            except Exception as exc:  # pylint: disable=broad-except
                errors.append(exc)

        with mock.patch.object(_FakeSecurityContext, "step", concurrent_step):
            threads = [
                threading.Thread(target=worker),
                threading.Thread(target=worker),
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=5.0)

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)

    def test_async_flow_attaches_header(self):
        seen = []

        def handler(request):
            seen.append(_token_of(request))
            return httpx.Response(200)

        response = asyncio.run(self._aget(self._auth(), handler))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(seen, ["token-1"])

    def test_async_flow_retries_once_after_401(self):
        statuses = [401, 200]

        def handler(request):
            return httpx.Response(statuses.pop(0))

        response = asyncio.run(self._aget(self._auth(), handler))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(self.fake.credentials), 2)

    def test_sync_flow_retries_streaming_body_after_401(self):
        auth = self._auth()
        self.assertTrue(auth.requires_request_body)
        transport = _StreamingSyncTransport([401, 200])

        def body_stream():
            yield b"hello "
            yield b"world"

        client = httpx.Client(transport=transport, auth=auth)
        self.addCleanup(client.close)
        response = client.post(
            "http://gravitino.example/api", content=body_stream()
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(transport.bodies, [b"hello world", b"hello world"])

    def test_async_flow_retries_streaming_body_after_401(self):
        auth = self._auth()
        transport = _StreamingAsyncTransport([401, 200])

        async def body_stream():
            yield b"hello "
            yield b"world"

        async def run():
            async with httpx.AsyncClient(
                transport=transport, auth=auth
            ) as client:
                return await client.post(
                    "http://gravitino.example/api", content=body_stream()
                )

        response = asyncio.run(run())

        self.assertEqual(response.status_code, 200)
        self.assertEqual(transport.bodies, [b"hello world", b"hello world"])

    def test_reset_ignores_stale_credentials(self):
        auth = self._auth()
        _, creds_1 = auth._authorization()
        auth._reset(creds_1)
        _, creds_2 = auth._authorization()

        self.assertIsNot(creds_1, creds_2)
        auth._reset(creds_1)
        self.assertIs(auth._creds, creds_2)
        auth._reset(creds_2)
        self.assertIsNone(auth._creds)

    def test_concurrent_401_does_not_wipe_fresh_credentials(self):
        auth = self._auth()

        async def run():
            both_initial_sent = asyncio.Event()
            first_retry_done = asyncio.Event()
            initial_count = 0

            async def handler(request):
                nonlocal initial_count
                if request.url.path == "/a":
                    if initial_count < 2:
                        initial_count += 1
                        if initial_count == 2:
                            both_initial_sent.set()
                        await both_initial_sent.wait()
                        return httpx.Response(401)
                    first_retry_done.set()
                    return httpx.Response(200)

                if initial_count < 2:
                    initial_count += 1
                    if initial_count == 2:
                        both_initial_sent.set()
                    await both_initial_sent.wait()
                    await first_retry_done.wait()
                    return httpx.Response(401)
                return httpx.Response(200)

            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler), auth=auth
            ) as client:
                resp_a, resp_b = await asyncio.gather(
                    client.get("http://gravitino.example/a"),
                    client.get("http://gravitino.example/b"),
                )
                return resp_a.status_code, resp_b.status_code

        statuses = asyncio.run(run())

        self.assertEqual(statuses, (200, 200))
        # Only one re-acquisition should happen across both concurrent 401s.
        self.assertEqual(len(self.fake.credentials), 2)


class TestSettingKerberos(unittest.TestCase):
    def test_has_kerberos_requires_a_principal(self):
        self.assertFalse(Setting().has_kerberos())
        self.assertFalse(Setting(kerberos_principal="  ").has_kerberos())
        self.assertTrue(Setting(kerberos_principal=PRINCIPAL).has_kerberos())

    def test_resolved_spn_defaults_to_http_host_and_realm(self):
        setting = Setting(
            gravitino_uri="http://gravitino.example:8090",
            kerberos_principal=PRINCIPAL,
        )

        self.assertEqual(
            setting.resolved_spn(), "HTTP/gravitino.example@EXAMPLE.COM"
        )

    def test_explicit_spn_wins(self):
        setting = Setting(
            gravitino_uri="http://10.0.0.1:8090",
            kerberos_principal=PRINCIPAL,
            kerberos_spn=SPN,
        )

        self.assertEqual(setting.resolved_spn(), SPN)

    def test_validate_rejects_principal_without_realm(self):
        for bad_principal in ("hadoop/host", "user@", "@EXAMPLE.COM", "@"):
            with self.subTest(principal=bad_principal):
                with self.assertRaises(ValueError) as ctx:
                    Setting(
                        kerberos_principal=bad_principal
                    ).validate_kerberos()
                self.assertIn("realm", str(ctx.exception))

    def test_validate_accepts_http_initiator_principal(self):
        Setting(
            kerberos_principal="HTTP/client.example@EXAMPLE.COM"
        ).validate_kerberos()

    def test_resolved_spn_rejects_non_http_spn(self):
        for bad_spn in (
            "hdfs/host@EXAMPLE.COM",
            "http/host@EXAMPLE.COM",
            "HTTP/@EXAMPLE.COM",
            "HTTP/",
        ):
            with self.subTest(spn=bad_spn):
                setting = Setting(
                    kerberos_principal=PRINCIPAL,
                    kerberos_spn=bad_spn,
                )
                with self.assertRaises(ValueError) as ctx:
                    setting.resolved_spn()
                self.assertIn("HTTP/", str(ctx.exception))
                with self.assertRaises(ValueError):
                    setting.validate_kerberos()

    def test_validate_rejects_unreadable_keytab(self):
        with self.assertRaises(ValueError) as ctx:
            Setting(
                kerberos_principal=PRINCIPAL,
                kerberos_keytab="/nonexistent/mcp.keytab",
            ).validate_kerberos()

        self.assertIn("does not exist", str(ctx.exception))

    def test_validate_rejects_directory_as_keytab(self):
        with tempfile.TemporaryDirectory() as keytab_dir:
            with self.assertRaises(ValueError) as ctx:
                Setting(
                    kerberos_principal=PRINCIPAL,
                    kerberos_keytab=keytab_dir,
                ).validate_kerberos()

        self.assertIn("not a file", str(ctx.exception))

    def test_resolved_spn_rejects_uri_without_hostname(self):
        for bad_uri in ("", "http:///api", "gravitino:8090"):
            with self.subTest(uri=bad_uri):
                setting = Setting(
                    gravitino_uri=bad_uri,
                    kerberos_principal=PRINCIPAL,
                )
                with self.assertRaises(ValueError):
                    setting.resolved_spn()
                with self.assertRaises(ValueError):
                    setting.validate_kerberos()

        # An explicit --kerberos-spn does not depend on gravitino_uri hostname.
        setting = Setting(
            gravitino_uri="http:///api",
            kerberos_principal=PRINCIPAL,
            kerberos_spn=SPN,
        )
        self.assertEqual(setting.resolved_spn(), SPN)
        setting.validate_kerberos()

    def test_validate_rejects_accessories_without_principal(self):
        for field in ("kerberos_keytab", "kerberos_spn", "kerberos_ccache"):
            with self.subTest(field=field):
                with self.assertRaises(ValueError) as ctx:
                    Setting(**{field: "value"}).validate_kerberos()
                self.assertIn(
                    "--kerberos-principal is required", str(ctx.exception)
                )

    def test_validate_accepts_readable_keytab(self):
        with tempfile.NamedTemporaryFile() as keytab:
            Setting(
                kerberos_principal=PRINCIPAL, kerberos_keytab=keytab.name
            ).validate_kerberos()

    def test_kerberos_counts_as_service_identity(self):
        self.assertTrue(
            Setting(kerberos_principal=PRINCIPAL).has_service_identity()
        )

    def test_str_includes_kerberos_fields(self):
        rendered = str(
            Setting(
                kerberos_principal=PRINCIPAL,
                kerberos_keytab="/etc/krb5.keytab",
                kerberos_spn=SPN,
            )
        )

        self.assertIn(f"kerberos_principal={PRINCIPAL}", rendered)
        self.assertIn("kerberos_keytab=/etc/krb5.keytab", rendered)
        self.assertIn(f"kerberos_spn={SPN}", rendered)


class TestServiceKerberosAuth(unittest.TestCase):
    def test_service_auth_returns_kerberos_hook(self):
        auth = _service_auth(Setting(kerberos_principal=PRINCIPAL))

        self.assertIsInstance(auth, KerberosAuth)
        self.assertEqual(auth.principal, PRINCIPAL)
        self.assertEqual(auth.spn, "HTTP/127.0.0.1@EXAMPLE.COM")

    def test_token_wins_over_kerberos(self):
        with self.assertLogs(
            "mcp_server.core.context", level="WARNING"
        ) as logs:
            auth = _service_auth(
                Setting(token="secret", kerberos_principal=PRINCIPAL)
            )

        self.assertIsNone(auth)
        self.assertIn("Ignoring Kerberos", "\n".join(logs.output))

    def test_kerberos_wins_over_oauth(self):
        with self.assertLogs(
            "mcp_server.core.context", level="WARNING"
        ) as logs:
            auth = _service_auth(
                Setting(
                    kerberos_principal=PRINCIPAL,
                    oauth_token_endpoint="https://idp/token",
                    oauth_client_id="mcp",
                    oauth_client_secret="s3cret",
                )
            )

        self.assertIsInstance(auth, KerberosAuth)
        self.assertIn("Ignoring OAuth", "\n".join(logs.output))

    def test_fallback_principal_labels_the_service_identity(self):
        setting = Setting(kerberos_principal=PRINCIPAL)

        self.assertEqual(
            service_fallback_principal(setting), f"kerberos:{PRINCIPAL}"
        )
        # Kerberos has no static header value to report.
        self.assertEqual(service_fallback_authorization(setting), "")

    def test_fallback_principal_empty_when_token_wins(self):
        setting = Setting(token="secret", kerberos_principal=PRINCIPAL)

        self.assertEqual(service_fallback_principal(setting), "")

    def test_fallback_principal_empty_without_kerberos(self):
        self.assertEqual(service_fallback_principal(Setting()), "")


class TestAuditPrincipal(unittest.TestCase):
    def test_fallback_principal_is_used_without_a_request_header(self):
        with mock.patch(
            "mcp_server.server._get_request_authorization", return_value=""
        ):
            principal = _get_principal_from_request("", f"kerberos:{PRINCIPAL}")

        self.assertEqual(principal, f"kerberos:{PRINCIPAL}")

    def test_request_header_takes_priority_over_fallback_principal(self):
        with mock.patch(
            "mcp_server.server._get_request_authorization",
            return_value="Bearer incoming",
        ):
            principal = _get_principal_from_request("", f"kerberos:{PRINCIPAL}")

        digest = hashlib.sha256(b"incoming").hexdigest()[:16]
        self.assertEqual(principal, f"bearer:{digest}")

    def test_anonymous_when_nothing_is_configured(self):
        with mock.patch(
            "mcp_server.server._get_request_authorization", return_value=""
        ):
            self.assertEqual(_get_principal_from_request(), "anonymous")


class TestCliKerberos(unittest.TestCase):
    def test_parse_args_reads_kerberos_flags(self):
        with mock.patch.object(
            sys,
            "argv",
            [
                "prog",
                "--kerberos-principal",
                PRINCIPAL,
                "--kerberos-keytab",
                "/etc/krb5.keytab",
                "--kerberos-spn",
                SPN,
                "--kerberos-ccache",
                "/tmp/krb5cc",
            ],
        ):
            args = _parse_args()

        self.assertEqual(args.kerberos_principal, PRINCIPAL)
        self.assertEqual(args.kerberos_keytab, "/etc/krb5.keytab")
        self.assertEqual(args.kerberos_spn, SPN)
        self.assertEqual(args.kerberos_ccache, "/tmp/krb5cc")

    def test_parse_args_reads_kerberos_env(self):
        env = {
            "GRAVITINO_KERBEROS_PRINCIPAL": PRINCIPAL,
            "GRAVITINO_KERBEROS_KEYTAB": "/etc/krb5.keytab",
            "GRAVITINO_KERBEROS_SPN": SPN,
            "GRAVITINO_KERBEROS_CCACHE": "/tmp/krb5cc",
        }
        with mock.patch.dict("os.environ", env), mock.patch.object(
            sys, "argv", ["prog"]
        ):
            args = _parse_args()

        self.assertEqual(args.kerberos_principal, PRINCIPAL)
        self.assertEqual(args.kerberos_keytab, "/etc/krb5.keytab")
        self.assertEqual(args.kerberos_spn, SPN)
        self.assertEqual(args.kerberos_ccache, "/tmp/krb5cc")

    def test_invalid_kerberos_configuration_exits(self):
        with mock.patch("mcp_server.main._init_logging"), mock.patch(
            "mcp_server.main.GravitinoMCPServer"
        ), mock.patch.object(
            sys, "argv", ["prog", "--kerberos-principal", "hadoop/host"]
        ):
            with self.assertRaises(SystemExit) as ctx:
                do_main()

        self.assertEqual(ctx.exception.code, 1)

    def test_token_skips_kerberos_validation_in_do_main(self):
        with mock.patch("mcp_server.main._init_logging"), mock.patch(
            "mcp_server.main.GravitinoMCPServer"
        ) as server_cls, mock.patch.object(
            sys,
            "argv",
            [
                "prog",
                "--token",
                "static-secret",
                "--kerberos-principal",
                PRINCIPAL,
                "--kerberos-keytab",
                "/nonexistent/stale.keytab",
            ],
        ):
            do_main()

        server_cls.assert_called_once()
        server_cls.return_value.run.assert_called_once()

    def test_whitespace_token_still_validates_kerberos_in_do_main(self):
        with mock.patch("mcp_server.main._init_logging"), mock.patch(
            "mcp_server.main.GravitinoMCPServer"
        ), mock.patch.object(
            sys,
            "argv",
            [
                "prog",
                "--token",
                "   ",
                "--kerberos-principal",
                PRINCIPAL,
                "--kerberos-keytab",
                "/nonexistent/stale.keytab",
            ],
        ):
            with self.assertRaises(SystemExit) as ctx:
                do_main()

        self.assertEqual(ctx.exception.code, 1)


class TestContextKerberos(unittest.TestCase):
    def setUp(self):
        self.fake = _FakeGSSAPI()
        patcher = mock.patch.object(kerberos_module, "gssapi", self.fake)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_context_passes_the_kerberos_hook_to_rest_clients(self):
        with mock.patch(
            "mcp_server.core.context.RESTClientFactory.create_rest_client"
        ) as create:
            GravitinoContext(
                Setting(metalake="ml", kerberos_principal=PRINCIPAL)
            )

        auth = create.call_args.kwargs["auth"]
        self.assertIsInstance(auth, KerberosAuth)

    def test_token_skips_kerberos_validation_in_context(self):
        setting = Setting(
            metalake="ml",
            token="static-secret",
            kerberos_principal=PRINCIPAL,
            kerberos_keytab="/nonexistent/stale.keytab",
        )
        with mock.patch(
            "mcp_server.core.context.RESTClientFactory.create_rest_client"
        ) as create, self.assertLogs(
            "mcp_server.core.context", level="WARNING"
        ) as logs:
            GravitinoContext(setting)

        self.assertIsNone(create.call_args.kwargs["auth"])
        self.assertIn("Ignoring Kerberos", "\n".join(logs.output))

    def test_whitespace_token_still_validates_kerberos_in_context(self):
        setting = Setting(
            metalake="ml",
            token="   ",
            kerberos_principal=PRINCIPAL,
            kerberos_keytab="/nonexistent/stale.keytab",
        )
        with self.assertRaises(ValueError):
            GravitinoContext(setting)

    def test_missing_gssapi_fails_startup(self):
        with mock.patch.object(kerberos_module, "gssapi", None), mock.patch(
            "mcp_server.core.context.RESTClientFactory.create_rest_client"
        ):
            with self.assertRaises(KerberosUnavailable):
                GravitinoContext(Setting(kerberos_principal=PRINCIPAL))

    def test_unsupported_credential_store_fails_startup(self):
        original = NotImplementedError(
            "Your GSSAPI implementation does not have support for "
            "manipulating credential stores"
        )
        with mock.patch.object(
            self.fake, "Credentials", side_effect=original
        ), mock.patch(
            "mcp_server.core.context.RESTClientFactory.create_rest_client"
        ):
            with self.assertRaises(KerberosUnavailable) as ctx:
                GravitinoContext(
                    Setting(
                        kerberos_principal=PRINCIPAL,
                        kerberos_ccache="/tmp/krb5cc",
                    )
                )

        self.assertIs(ctx.exception.__cause__, original)

    def test_transient_kdc_error_does_not_fail_startup(self):
        with mock.patch.object(
            self.fake,
            "Credentials",
            side_effect=_FakeGSSAPI.exceptions.GSSError("KDC unreachable"),
        ), mock.patch(
            "mcp_server.core.context.RESTClientFactory.create_rest_client"
        ), self.assertLogs(
            "mcp_server.core.context", level="ERROR"
        ) as logs:
            GravitinoContext(Setting(kerberos_principal=PRINCIPAL))

        self.assertIn(
            "Kerberos service identity unavailable", "\n".join(logs.output)
        )


class TestKerberosMcpErrorRedaction(unittest.TestCase):
    """Verify raw GSS diagnostics never leak through MCP tool error responses."""

    def setUp(self):
        RESTClientFactory.set_rest_client(PlainRESTClientOperation)
        self.fake = _FakeGSSAPI()
        patcher = mock.patch.object(kerberos_module, "gssapi", self.fake)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _call_get_list_of_catalogs(self, setting: Setting):
        original_init = _GravitinoAsyncClient.__init__

        def init_with_transport(client, *args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(
                lambda request: httpx.Response(200, json={"identifiers": []})
            )
            original_init(client, *args, **kwargs)

        async def _run():
            with mock.patch.object(
                _GravitinoAsyncClient, "__init__", init_with_transport
            ):
                server = GravitinoMCPServer(setting)
                async with Client(server.mcp) as client:
                    return await client.call_tool_mcp(
                        "get_list_of_catalogs", {}
                    )

        return asyncio.run(_run())

    def test_gss_error_diagnostics_are_not_leaked_to_mcp_callers(self):
        marker = "SYNTHETIC_SECRET_CCACHE=/var/run/secret/krb5cc_42"
        setting = Setting(
            metalake="authz",
            kerberos_principal=PRINCIPAL,
        )

        # Case 1: initial _acquire() fails on startup and on the tool call.
        with mock.patch.object(
            self.fake,
            "Credentials",
            side_effect=_FakeGSSAPI.exceptions.GSSError(f"init fail: {marker}"),
        ), self.assertLogs("mcp_server.core.kerberos", level="ERROR") as logs:
            result = self._call_get_list_of_catalogs(setting)

        self._assert_redacted_internal_error(result, marker)
        self.assertIn(marker, "\n".join(logs.output))

        # Case 2: initial _acquire() succeeds, step() fails once, re-acquire fails.
        original_credentials = self.fake.Credentials
        acquire_calls = 0

        def fail_on_reacquire(*args, **kwargs):
            nonlocal acquire_calls
            acquire_calls += 1
            if acquire_calls >= 2:
                raise _FakeGSSAPI.exceptions.GSSError(
                    f"reacquire fail: {marker}"
                )
            return original_credentials(*args, **kwargs)

        self.fake.fail_steps = 1
        with mock.patch.object(
            self.fake, "Credentials", side_effect=fail_on_reacquire
        ), self.assertLogs("mcp_server.core.kerberos", level="ERROR") as logs:
            result = self._call_get_list_of_catalogs(setting)

        self._assert_redacted_internal_error(result, marker)
        self.assertIn(marker, "\n".join(logs.output))

        # Case 3: initial _acquire() and re-acquire succeed, both step() calls fail.
        self.fake.fail_steps = 0
        with mock.patch.object(
            _FakeSecurityContext,
            "step",
            side_effect=_FakeGSSAPI.exceptions.GSSError(
                f"second step fail: {marker}"
            ),
        ), self.assertLogs("mcp_server.core.kerberos", level="ERROR") as logs:
            result = self._call_get_list_of_catalogs(setting)

        self._assert_redacted_internal_error(result, marker)
        self.assertIn(marker, "\n".join(logs.output))

    def test_kerberos_auth_error_preserves_cause(self):
        cause = _FakeGSSAPI.exceptions.GSSError("secret detail")
        auth = KerberosAuth(principal=PRINCIPAL, spn=SPN)

        with mock.patch.object(self.fake, "Credentials", side_effect=cause):
            with self.assertRaises(KerberosAuthenticationError) as ctx:
                auth.validate()

        self.assertIs(ctx.exception.__cause__, cause)
        self.assertNotIn("secret detail", str(ctx.exception))

    def _assert_redacted_internal_error(self, result, marker: str):
        self.assertTrue(result.isError)
        self.assertEqual(
            result.meta["org.apache.gravitino/error"]["category"],
            "internal_error",
        )
        body = "\n".join(getattr(item, "text", "") for item in result.content)
        self.assertIn("Kerberos authentication failed", body)
        self.assertNotIn(marker, body)
