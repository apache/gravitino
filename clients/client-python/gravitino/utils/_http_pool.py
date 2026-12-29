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

"""Optional, single-origin HTTP transport for the synchronous client."""

import re
import socket
from contextlib import contextmanager
from http.client import HTTPException, IncompleteRead, RemoteDisconnected
from threading import TIMEOUT_MAX
from urllib.error import URLError
from urllib.parse import unquote, urlsplit
from urllib.request import Request, getproxies, proxy_bypass

import urllib3
from urllib3 import exceptions as errors


class PoolTimeoutError(TimeoutError):
    """No connection became available. No request was sent."""


def _connection_error(error: errors.ConnectTimeoutError) -> URLError:
    if isinstance(error, errors.NameResolutionError):
        return URLError(socket.gaierror("Host name resolution failed"))
    if isinstance(error, errors.NewConnectionError):
        if isinstance(error.__cause__, ConnectionRefusedError):
            return URLError(ConnectionRefusedError("Connection refused"))
        return URLError(ConnectionError("Unable to connect"))
    return URLError(TimeoutError("Connection timed out"))


def _transport_error(error: Exception) -> Exception:
    """Expose stable failures without URLs, headers or library diagnostics."""
    if isinstance(error, errors.EmptyPoolError):
        return PoolTimeoutError("Timed out waiting for an HTTP connection")
    if isinstance(error, errors.ClosedPoolError):
        return RuntimeError("HTTP client is closed")
    if isinstance(error, errors.ConnectTimeoutError):
        return _connection_error(error)
    if isinstance(error, errors.ProxyError):
        return URLError("Proxy connection failed")
    if isinstance(error, errors.SSLError):
        return URLError("TLS connection failed")
    if isinstance(error, (errors.ReadTimeoutError, TimeoutError)):
        return TimeoutError("HTTP response timed out")
    if isinstance(error, errors.ProtocolError):
        cause = error.args[-1] if error.args else None
        if isinstance(cause, IncompleteRead):
            return IncompleteRead(b"", cause.expected)
        # RemoteDisconnected subclasses ConnectionResetError even for a clean EOF.
        if isinstance(cause, RemoteDisconnected):
            return RemoteDisconnected("Remote end closed connection without response")
        if isinstance(cause, ConnectionResetError):
            return ConnectionResetError("HTTP connection reset")
    return ConnectionError("HTTP exchange failed")


def _manager(origin, size):
    options = {"maxsize": size, "block": True, "retries": False}
    proxies = getproxies()
    proxy = proxies.get(origin.scheme) or proxies.get("all")
    if not proxy or proxy_bypass(origin.netloc):
        return urllib3.PoolManager(**options)

    address = urlsplit(proxy if "://" in proxy else "http://" + proxy)
    if address.scheme not in ("http", "https") or not address.hostname:
        raise ValueError("Unsupported HTTP proxy")
    headers = {}
    if address.username is not None:
        credentials = unquote(address.username) + ":" + unquote(address.password or "")
        headers = urllib3.make_headers(proxy_basic_auth=credentials)
    return urllib3.ProxyManager(
        f"{address.scheme}://{address.netloc.rsplit('@', 1)[-1]}",
        proxy_headers=headers,
        **options,
    )


class HTTPPool:
    """Hold the actual pool so closing it also retires connections on return."""

    def __init__(self, host: str, size: int):
        # A core-only installation may already have an unrelated urllib3 version.
        release = re.match(r"^(\d+)\.(\d+)\.(\d+)(?:$|[.+])", urllib3.__version__)
        if not release or not (2, 8, 1) <= tuple(map(int, release.groups())) < (3,):
            raise ImportError("Install apache-gravitino[http] for urllib3>=2.8.1,<3")
        try:
            origin = urlsplit(host)
            if (
                origin.scheme not in ("http", "https")
                or not origin.hostname
                or origin.username is not None
            ):
                raise ValueError("Invalid HTTP origin")
            self._origin = (origin.scheme, origin.netloc)
            manager = _manager(origin, size)
            self._pool = manager.connection_from_url(host)
            self._forward = (
                isinstance(manager, urllib3.ProxyManager) and origin.scheme == "http"
            )
        except (ValueError, errors.HTTPError, OSError):
            raise URLError("Invalid HTTP origin or proxy configuration") from None

    @staticmethod
    def validate_timeout(timeout):
        """Validate both socket and blocking queue timeouts before checkout."""
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not 0 < timeout <= TIMEOUT_MAX
        ):
            raise ValueError("HTTP pooling requires a positive finite request timeout")

    @contextmanager
    def open(self, request: Request, timeout):
        """Dispatch once. Discard an unread response before restoring capacity."""
        origin = urlsplit(request.full_url)
        if (origin.scheme, origin.netloc) != self._origin:
            raise ValueError("HTTP pool cannot change origin")
        headers = dict(request.header_items())
        headers.pop("Proxy-authorization", None)
        target = request.selector or "/"
        if self._forward:
            # HTTP proxies need absolute-form and the target's Host, not the proxy's.
            target = origin._replace(fragment="").geturl()
            headers.setdefault("Host", origin.netloc)
        try:
            response = self._pool.urlopen(
                request.get_method(),
                target,
                body=request.data,
                headers=headers,
                assert_same_host=not self._forward,
                redirect=False,
                retries=False,
                timeout=timeout,
                pool_timeout=timeout,
                preload_content=False,
                decode_content=False,
            )
            try:
                yield response
            finally:
                try:
                    response.close()
                finally:
                    response.release_conn()
        except (errors.HTTPError, HTTPException, OSError, ValueError) as error:
            raise _transport_error(error) from None

    def close(self):
        """Close idle connections and disable the pool permanently."""
        self._pool.close()
