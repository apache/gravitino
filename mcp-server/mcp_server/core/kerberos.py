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

"""httpx ``auth=`` hook for MCP -> Gravitino Kerberos (SPNEGO/Negotiate).

Gravitino's Kerberos authenticator accepts a single-round AP-REQ in the
``Authorization: Negotiate <base64>`` header whose service ticket targets the
Gravitino service principal (``HTTP/<fqdn>@<REALM>``). Although a service
ticket can be reused, each request requires a fresh AP-REQ carrying a new
authenticator (RFC 4120 section 3.2.3), so a Negotiate token MUST be produced
per request; only the initiator credential (TGT, sourced from a keytab holding
long-lived keys or from a credential cache) is cached.
"""

import asyncio
import base64
import logging
import threading
from collections.abc import AsyncGenerator, Generator
from typing import Optional

import httpx

try:
    import gssapi
except ImportError:  # pragma: no cover - reported by validate()
    gssapi = None

_LOG = logging.getLogger(__name__)

NEGOTIATE_SCHEME = "Negotiate"

_GSSAPI_REQUIRED = (
    "The 'gssapi' package is required for Kerberos authentication; install it "
    "in the MCP environment (for example `uv sync --extra kerberos`)."
)

_CRED_STORE_UNSUPPORTED = (
    "The installed GSSAPI implementation does not support credential store "
    "options (--kerberos-keytab / --kerberos-ccache); use an MIT "
    "Kerberos-backed gssapi build or pre-authenticate with kinit and omit "
    "--kerberos-keytab/--kerberos-ccache."
)

_AUTH_FAILED = (
    "Kerberos authentication failed; check MCP server logs for details."
)


class KerberosUnavailable(RuntimeError):
    """The Kerberos environment is permanently unusable (missing gssapi or store support)."""


class KerberosAuthenticationError(RuntimeError):
    """Runtime Kerberos/GSS failure with raw diagnostics kept in server logs."""


class KerberosAuth(httpx.Auth):
    """Produce a fresh AP-REQ per request and attach it as Negotiate."""

    requires_request_body = True
    requires_response_body = False

    def __init__(
        self,
        *,
        principal: str,
        spn: str,
        keytab: str = "",
        ccache: str = "",
    ):
        """Build the Gravitino service-identity hook.

        Args:
            principal: Initiator principal, e.g. ``hadoop/host@REALM``.
            spn: Gravitino service principal, e.g. ``HTTP/host@REALM``.
            keytab: Keytab holding long-lived keys for ``principal``; empty
                means use the process credential cache (``KRB5CCNAME``).
            ccache: Optional credential-cache location the GSS layer uses
                to cache the TGT obtained from the keytab.
        """
        self.principal = principal
        self.spn = spn
        self.keytab = keytab
        self.ccache = ccache
        # Only synchronize credential acquisition, replacement, and
        # invalidation; each SecurityContext.step() runs concurrently outside
        # the lock so slow service-ticket lookups do not serialize callers.
        self._lock = threading.Lock()
        self._creds: Optional[object] = None

    def validate(self) -> None:
        """Fail fast when the Kerberos stack or credential source is unusable."""
        if gssapi is None:
            raise KerberosUnavailable(_GSSAPI_REQUIRED)
        # Acquiring once proves the keytab/ccache can reach the KDC and that
        # the installed GSSAPI library supports any configured store options.
        self._current_creds()

    def _acquire(self) -> object:
        if gssapi is None:
            raise KerberosUnavailable(_GSSAPI_REQUIRED)
        try:
            name = gssapi.Name(
                self.principal, gssapi.NameType.kerberos_principal
            )
            store = {}
            if self.ccache:
                store["ccache"] = self.ccache
            if self.keytab:
                store["client_keytab"] = self.keytab
            if store:
                return gssapi.Credentials(
                    usage="initiate", name=name, store=store
                )
            return gssapi.Credentials(usage="initiate", name=name)
        except NotImplementedError as exc:
            raise KerberosUnavailable(_CRED_STORE_UNSUPPORTED) from exc
        except gssapi.exceptions.GSSError as exc:
            _LOG.error("Kerberos credential acquisition failed: %s", exc)
            raise KerberosAuthenticationError(_AUTH_FAILED) from exc

    def _current_creds(self) -> object:
        with self._lock:
            if self._creds is None:
                self._creds = self._acquire()
            return self._creds

    def _reacquire(self, failed_creds: object) -> object:
        with self._lock:
            if self._creds is failed_creds or self._creds is None:
                self._creds = self._acquire()
            return self._creds

    def _step(self, creds: object) -> str:
        """Create one AP-REQ and render it as an Authorization value."""
        ctx = gssapi.SecurityContext(
            name=gssapi.Name(self.spn, gssapi.NameType.kerberos_principal),
            creds=creds,
            mech=gssapi.MechType.kerberos,
        )
        token = ctx.step(None)
        if not token:
            _LOG.error(
                "Kerberos GSS context returned no initial token for %s",
                self.spn,
            )
            raise KerberosAuthenticationError(_AUTH_FAILED)
        return f"{NEGOTIATE_SCHEME} {base64.b64encode(token).decode('ascii')}"

    def _authorization(self) -> tuple[str, object]:
        """Return ``(Authorization header, creds used)``, re-acquiring once if needed."""
        creds = self._current_creds()
        try:
            return self._step(creds), creds
        except gssapi.exceptions.GSSError as exc:
            # An expired TGT is the common case; rebuild from the keytab
            # once before surfacing the failure.
            _LOG.warning(
                "Kerberos init failed (%s); re-acquiring credentials", exc
            )
            creds = self._reacquire(creds)
            try:
                return self._step(creds), creds
            except gssapi.exceptions.GSSError as retry_exc:
                _LOG.error(
                    "Kerberos token generation failed after re-acquiring "
                    "credentials: %s",
                    retry_exc,
                )
                raise KerberosAuthenticationError(_AUTH_FAILED) from retry_exc

    def _reset(self, failed_creds: object) -> None:
        """Clear the cached credential only when it is still the rejected one."""
        with self._lock:
            if self._creds is failed_creds:
                self._creds = None

    def auth_flow(
        self, request: httpx.Request
    ) -> Generator[httpx.Request, httpx.Response, None]:
        """Attach a fresh ticket; retry once after a rejected one."""
        if self.requires_request_body:
            request.read()
        header, creds = self._authorization()
        request.headers["Authorization"] = header
        response = yield request
        if response.status_code != 401:
            return
        self._reset(creds)
        header, _ = self._authorization()
        request.headers["Authorization"] = header
        yield request

    async def async_auth_flow(
        self, request: httpx.Request
    ) -> AsyncGenerator[httpx.Request, httpx.Response]:
        """Same as ``auth_flow`` without blocking the event loop."""
        if self.requires_request_body:
            await request.aread()
        header, creds = await asyncio.to_thread(self._authorization)
        request.headers["Authorization"] = header
        response = yield request
        if response.status_code != 401:
            return
        await asyncio.to_thread(self._reset, creds)
        header, _ = await asyncio.to_thread(self._authorization)
        request.headers["Authorization"] = header
        yield request
