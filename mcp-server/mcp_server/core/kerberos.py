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
``Authorization: Negotiate <base64>`` header whose ticket targets the
Gravitino service principal (``HTTP/<fqdn>@<REALM>``). Kerberos tickets are
single-use, so a token MUST be produced per request; only the initiator
credential (TGT, sourced from a keytab or a credential cache) is cached.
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


class KerberosUnavailable(RuntimeError):
    """The ``gssapi`` package is not installed in this environment."""


class KerberosAuth(httpx.Auth):
    """Acquire a Kerberos ticket per request and attach it as Negotiate."""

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
            keytab: Keytab holding ``principal``; empty means use the
                process credential cache (``KRB5CCNAME``).
            ccache: Optional credential-cache location the GSS layer uses
                to cache the TGT obtained from the keytab.
        """
        self.principal = principal
        self.spn = spn
        self.keytab = keytab
        self.ccache = ccache
        self._lock = threading.Lock()
        self._creds: Optional[object] = None

    def principal_label(self) -> str:
        """Return the identity used for audit attribution."""
        return f"kerberos:{self.principal}"

    def validate(self) -> None:
        """Fail fast when the Kerberos stack or credential source is unusable."""
        if gssapi is None:
            raise KerberosUnavailable(_GSSAPI_REQUIRED)
        # Acquiring once proves the keytab/ccache can reach the KDC.
        with self._lock:
            if self._creds is None:
                self._creds = self._acquire()

    def _acquire(self):
        if gssapi is None:
            # validate() already logged this at startup; a tool call that
            # arrives afterwards must still fail with a readable message.
            raise KerberosUnavailable(_GSSAPI_REQUIRED)
        name = gssapi.Name(self.principal, gssapi.NameType.kerberos_principal)
        store = {}
        if self.ccache:
            store["ccache"] = self.ccache
        if self.keytab:
            store["client_keytab"] = self.keytab
        if store:
            return gssapi.Credentials(usage="initiate", name=name, store=store)
        return gssapi.Credentials(usage="initiate", name=name)

    def _token(self) -> str:
        """Create one AP-REQ and render it as an Authorization value."""
        ctx = gssapi.SecurityContext(
            name=gssapi.Name(self.spn, gssapi.NameType.kerberos_principal),
            creds=self._creds,
            mech=gssapi.MechType.kerberos,
        )
        token = ctx.step(None)
        if not token:
            raise RuntimeError(
                f"Kerberos GSS context returned no initial token for {self.spn}"
            )
        return f"{NEGOTIATE_SCHEME} {base64.b64encode(token).decode('ascii')}"

    def _authorization(self) -> tuple[str, object]:
        """Return ``(Authorization header, creds used)``, re-acquiring if needed."""
        with self._lock:
            if self._creds is None:
                self._creds = self._acquire()
            try:
                return self._token(), self._creds
            except gssapi.exceptions.GSSError as exc:
                # An expired TGT is the common case; rebuild from the keytab
                # once before surfacing the failure.
                _LOG.warning(
                    "Kerberos init failed (%s); re-acquiring credentials", exc
                )
                self._creds = self._acquire()
                return self._token(), self._creds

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
