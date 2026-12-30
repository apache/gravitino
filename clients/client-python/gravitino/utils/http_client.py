"""
MIT License

Copyright (c) 2016 Dhamu

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
"""

import json as _json
import re
from contextlib import nullcontext, suppress
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from http.client import IncompleteRead, RemoteDisconnected
from importlib import import_module
from math import isfinite
from random import uniform
from threading import Lock
from time import monotonic, sleep, time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from gravitino.auth.auth_constants import AuthConstants
from gravitino.auth.auth_data_provider import AuthDataProvider
from gravitino.client.gravitino_client_config import GravitinoClientConfig
from gravitino.constants.error import ErrorConstants
from gravitino.typing import JSONType

from gravitino.dto.responses.error_response import ErrorResponse
from gravitino.dto.responses.oauth2_error_response import OAuth2ErrorResponse
from gravitino.exceptions.base import (
    BadRequestException,
    HTTPResponseException,
    UnknownError,
)
from gravitino.exceptions.handlers.error_handler import ErrorHandler

# The email parser skips the weekday and accepts missing zones and trailing
# text. Limit its input to the three HTTP-date formats in RFC 9110 section 5.6.7.
_SHORT_WEEKDAY = r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)"
_LONG_WEEKDAY = r"(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)"
_HTTP_DATE = re.compile(
    rf"(?:{_SHORT_WEEKDAY}, "
    r"\d{2} [A-Za-z]{3} \d{4}"
    rf"|{_LONG_WEEKDAY}, "
    r"\d{2}-[A-Za-z]{3}-\d{2}) \d{2}:\d{2}:\d{2} GMT"
    rf"|{_SHORT_WEEKDAY} "
    r"[A-Za-z]{3} [ \d]\d \d{2}:\d{2}:\d{2} \d{4}",
    re.ASCII,
)


def _retry_after_seconds(value: str | None) -> float:
    """Convert a server hint once. The operation deadline stays monotonic."""
    if not isinstance(value, str) or not value:
        return 0
    value = value.strip()
    if value.isascii() and value.isdecimal():
        return float(value)
    if not _HTTP_DATE.fullmatch(value):
        return 0
    try:
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            # The obsolete asctime form of HTTP-date is also in GMT.
            date = date.replace(tzinfo=timezone.utc)
        return max(0, date.timestamp() - time())
    except (TypeError, ValueError, OverflowError, OSError):
        return 0


def _check_retry_timeout(timeout):
    try:
        if not isinstance(timeout, bool) and isfinite(timeout) and timeout > 0:
            return
    except (TypeError, OverflowError):
        pass
    raise ValueError("Retries require a finite positive request timeout")


@dataclass
class _Failure:
    """Keep HTTP metadata separate from the domain error until the last attempt."""

    error: ErrorResponse | HTTPResponseException | OSError
    retryable: bool = False
    retry_after: str | None = None


class _NoRedirectHandler(HTTPRedirectHandler):
    """Refuse redirects so credentials are never forwarded to another origin."""

    def http_error_302(self, req, fp, code, msg, headers):
        # Returning None lets the default HTTP error handler raise HTTPError
        # for the original request, without parsing the Location header
        # first. Parsing it here could raise ValueError for a malformed
        # target, leaking it and bypassing the HTTPError cleanup.
        return None

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


class Response:
    def __init__(self, response, *, request_url=None):
        self._status_code = (
            response.getcode() if request_url is None else response.status
        )
        self._body = response.read()
        self._headers = response.info()
        self._url = response.url if request_url is None else request_url

    @property
    def status_code(self):
        return self._status_code

    @property
    def url(self):
        return self._url

    @property
    def body(self):
        return self._body

    @property
    def headers(self):
        return self._headers

    def json(self):
        if self.body:
            return _json.loads(self.body.decode("utf-8"))
        return None


class _ClientResources:
    """Keep the transport fixed and retry cleanup only for failed resources."""

    def __init__(self, pool, provider):
        self.closed = False
        self.pool = pool
        self._pool_closed = False
        self._provider = provider
        self._lock = Lock() if pool is not None else nullcontext()

    def close(self):
        with self._lock:
            self.closed = True
            try:
                if self.pool is not None and not self._pool_closed:
                    self.pool.close()
                    self._pool_closed = True
            finally:
                if self._provider is not None:
                    self._provider.close()
                    self._provider = None


class HTTPClient:
    FORMDATA_HEADER = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Accept": "application/vnd.gravitino.v1+json",
    }

    JSON_HEADER = {
        "Content-Type": "application/json",
        "Accept": "application/vnd.gravitino.v1+json",
    }

    def __init__(
        self,
        host,
        *,
        request_headers=None,
        client_config=None,
        is_debug=False,
        auth_data_provider: AuthDataProvider = None,
    ) -> None:
        self._config = GravitinoClientConfig.build_from_properties(client_config)
        self.host = host
        self.request_headers = dict(request_headers or {})
        self.timeout = self._config.get_client_request_timeout()
        if self._config.max_attempts > 1:
            _check_retry_timeout(self.timeout)
        self.is_debug = is_debug
        self.auth_data_provider = auth_data_provider
        size = self._config.get_connection_pool_size()
        pool = None
        if size is not None:
            try:
                pool_type = import_module("gravitino.utils._http_pool").HTTPPool
            except ImportError:
                raise ImportError(
                    "Install apache-gravitino[http] to enable HTTP connection pooling"
                ) from None
            pool_type.validate_timeout(self.timeout)
            pool = pool_type(host, size)
        self._resources = _ClientResources(pool, self.auth_data_provider)

    def _build_url(self, endpoint=None, params=None):
        url = self.host

        if endpoint:
            url = f"{url.rstrip('/')}/{endpoint.lstrip('/')}"

        if params:
            params = {k: v for k, v in params.items() if v is not None}
            url_values = urlencode(sorted(params.items()), True)
            url = f"{url}?{url_values}"

        return url

    def _update_headers(self, request_headers):
        merged_headers = self.request_headers.copy()
        merged_headers.update(request_headers)
        return merged_headers

    def _mask_auth_headers(self, headers):
        if self.is_debug:
            return headers

        _headers = {}
        for key, value in headers.items():
            if key.lower() == "authorization":
                _headers[key] = "******"
            else:
                _headers[key] = value
        return _headers

    def _build_request(self, method, url, data, headers):
        request = Request(url, data=data, headers=headers, method=method)
        if self.auth_data_provider is not None:
            request.add_header(
                AuthConstants.HTTP_HEADER_AUTHORIZATION,
                self.auth_data_provider.get_token_data().decode("utf-8"),
            )
        return request

    def _make_request(
        self, method, url, data, headers, timeout, attempts
    ) -> tuple[bool, Response | ErrorResponse]:
        if self._resources.pool is not None:
            request = self._build_request(method, url, data, headers)
            if self._resources.closed:
                raise RuntimeError("HTTP client is closed")
            return self._make_pooled_request(request, timeout)

        deadline = None
        if attempts > 1:
            _check_retry_timeout(timeout)
            deadline = monotonic() + (self._config.retry_timeout or timeout)

        opener = build_opener(_NoRedirectHandler())
        backoff = 0.1
        result = None
        while attempts:
            if deadline is not None and monotonic() >= deadline:
                break
            # Provider errors are terminal, even when the token request timed out.
            request = self._build_request(method, url, data, headers)
            attempt_timeout = timeout
            if deadline is not None:
                attempt_timeout = min(timeout, deadline - monotonic())
                if attempt_timeout <= 0:
                    break

            result = self._send(opener, request, attempt_timeout)
            if isinstance(result, Response):
                return True, result
            attempts -= 1
            if deadline is None or not attempts or not result.retryable:
                break
            delay = max(uniform(0, backoff), _retry_after_seconds(result.retry_after))
            if delay >= deadline - monotonic():
                break
            sleep(delay)
            backoff = min(2.0, backoff * 2)

        if result is None:
            raise TimeoutError("Retry budget expired before sending request")
        if isinstance(result.error, ErrorResponse):
            return False, result.error
        raise result.error

    def _send(self, opener, request, timeout) -> Response | _Failure:
        """Perform one exchange, releasing the response before any backoff."""
        host = request.host
        response = None
        try:
            response = opener.open(request, timeout=timeout)
            try:
                return Response(response)
            finally:
                with suppress(OSError):
                    response.close()
        except HTTPError as err:
            try:
                if 300 <= err.code < 400:
                    return _Failure(
                        self._http_response_exception(
                            err.code, request, "Redirects are disabled"
                        )
                    )
                hint = (err.headers or {}).get("Retry-After")
                try:
                    error = self._read_error_response(err, request)
                except HTTPResponseException as fallback:
                    return _Failure(fallback, err.code in (429, 502, 503, 504), hint)
                retryable = (
                    err.code == 503
                    and error.code() == ErrorConstants.SERVICE_UNAVAILABLE_CODE
                )
                return _Failure(error, retryable, hint)
            finally:
                with suppress(OSError):
                    err.close()
        except OSError as err:
            # urllib rewrites the host for proxies. Once headers have arrived,
            # a body read failure cannot be a proxy setup failure.
            if response is None and (request.host != host or request.has_proxy()):
                raise
            cause = err.reason if isinstance(err, URLError) else err
            # RemoteDisconnected is also a protocol error, not a confirmed reset.
            if isinstance(cause, RemoteDisconnected) or not isinstance(
                cause, (ConnectionRefusedError, ConnectionResetError, TimeoutError)
            ):
                raise
            return _Failure(err, retryable=True)

    def _make_pooled_request(self, request, timeout):
        status = None
        try:
            with self._resources.pool.open(request, timeout) as response:
                status = response.status
                if 200 <= status < 300:
                    return True, Response(response, request_url=request.full_url)
                if 300 <= status < 400:
                    raise self._http_response_exception(
                        status, request, "Redirects are disabled"
                    )
                body = response.read()
        except (IncompleteRead, OSError):
            if status is None or status < 400:
                raise
            raise self._http_response_exception(
                status, request, "Unable to read error response"
            ) from None
        return False, self._decode_error_response(status, request, body)

    def _read_error_response(self, err, request) -> ErrorResponse:
        try:
            err_body = err.read()
        except (IncompleteRead, OSError):
            raise self._http_response_exception(
                err.code, request, "Unable to read error response"
            ) from None
        return self._decode_error_response(err.code, request, err_body)

    def _decode_error_response(self, status, request, err_body) -> ErrorResponse:
        if not err_body:
            raise self._http_response_exception(
                status, request, "Empty error response"
            ) from None

        try:
            response = self._parse_error_response(err_body)
            response.validate()
        except (ValueError, TypeError, KeyError, BadRequestException, RecursionError):
            raise self._http_response_exception(
                status, request, "Invalid error response"
            ) from None
        return response

    @staticmethod
    def _http_response_exception(status, request, reason) -> HTTPResponseException:
        endpoint = "<unknown endpoint>"
        try:
            address = urlsplit(request.full_url)
            hostname = address.hostname
            if address.scheme in ("http", "https") and hostname:
                host = f"[{hostname}]" if ":" in hostname else hostname
                port = address.port
                endpoint = f"{address.scheme}://{host}"
                if port is not None:
                    endpoint = f"{endpoint}:{port}"
        except ValueError:
            pass
        return HTTPResponseException(status, request.get_method(), endpoint, reason)

    def _parse_error_response(self, err_body: bytes) -> ErrorResponse:
        json_err_body = _json.loads(err_body)
        if not isinstance(json_err_body, dict):
            raise ValueError("Error response must be an object")
        if "code" in json_err_body:
            code = json_err_body["code"]
            if not isinstance(code, int) or isinstance(code, bool) or code < 0:
                raise ValueError("Invalid error code")
            for name in ("type", "message"):
                value = json_err_body.get(name)
                if not isinstance(value, str) or not value.strip():
                    raise ValueError("Invalid error field")
            stack = json_err_body.get("stack")
            if stack is not None and (
                not isinstance(stack, list)
                or any(not isinstance(item, str) for item in stack)
            ):
                raise ValueError("Invalid error stack")
            # Construct from validated fields so internal aliases cannot override them.
            return ErrorResponse(
                code, json_err_body["type"], json_err_body["message"], stack
            )
        error = json_err_body.get("error")
        description = json_err_body.get("error_description")
        if not isinstance(error, str) or not error:
            raise ValueError("Invalid OAuth2 error")
        if description is not None and not isinstance(description, str):
            raise ValueError("Invalid OAuth2 error description")
        stack = json_err_body.get("stack")
        if stack is not None and (
            not isinstance(stack, list)
            or any(not isinstance(item, str) for item in stack)
        ):
            raise ValueError("Invalid OAuth2 error stack")
        return OAuth2ErrorResponse(None, error, description, stack)

    def _effective_timeout(self, timeout):
        if self._resources.pool is not None:
            if self._resources.closed:
                raise RuntimeError("HTTP client is closed")
            if timeout is not None and (isinstance(timeout, bool) or timeout != 0):
                self._resources.pool.validate_timeout(timeout)
        return timeout or self.timeout

    # pylint: disable=too-many-locals
    def _request(
        self,
        method,
        endpoint,
        params=None,
        json=None,
        data=None,
        headers=None,
        timeout=None,
        error_handler: ErrorHandler = None,
        retry_safe=False,
    ):
        method = method.upper()
        request_data = None

        if isinstance(data, (str, bytes)):
            request_data = data.encode("utf-8") if isinstance(data, str) else data
            request_headers = self._update_headers(self.JSON_HEADER)
        elif data:
            request_data = urlencode(data.to_dict()).encode()
            request_headers = self._update_headers(self.FORMDATA_HEADER)
        else:
            if json:
                request_data = json.to_json().encode("utf-8")

            request_headers = self._update_headers(self.JSON_HEADER)

        if headers:
            request_headers.update(headers)

        # A GET alone does not imply safe replay (e.g. Fileset rename context).
        eligible = retry_safe and method == "GET" and request_data is None
        is_success, resp = self._make_request(
            method,
            self._build_url(endpoint, params),
            request_data,
            request_headers,
            self._effective_timeout(timeout),
            self._config.max_attempts if eligible else 1,
        )

        if is_success:
            return resp

        if not isinstance(error_handler, ErrorHandler):
            raise UnknownError(
                f"Unknown error handler {type(error_handler).__name__}, error response body: {resp}"
            ) from None

        error_handler.handle(resp)

        # This code generally will not be run because the error handler should define the default behavior,
        # and raise appropriate
        raise UnknownError(
            f"Error handler {type(error_handler).__name__} can't handle this response, error response body: {resp}"
        ) from None

    def get(self, endpoint, params=None, headers=None, error_handler=None, **kwargs):
        return self._request(
            "get",
            endpoint,
            params=params,
            headers=headers,
            error_handler=error_handler,
            **kwargs,
        )

    def delete(self, endpoint, error_handler=None, **kwargs):
        return self._request("delete", endpoint, error_handler=error_handler, **kwargs)

    def post(self, endpoint, json=None, error_handler=None, **kwargs):
        return self._request(
            "post", endpoint, json=json, error_handler=error_handler, **kwargs
        )

    def put(self, endpoint, json=None, error_handler=None, **kwargs):
        return self._request(
            "put", endpoint, json=json, error_handler=error_handler, **kwargs
        )

    def patch(self, endpoint, json=None, error_handler=None, **kwargs):
        return self._request(
            "patch", endpoint, json=json, error_handler=error_handler, **kwargs
        )

    def post_form(self, endpoint, data=None, error_handler=None, **kwargs):
        return self._request(
            "post", endpoint, data=data, error_handler=error_handler, **kwargs
        )

    def close(self):
        self._resources.close()


def unpack(path: str):
    def decorator(func):
        def wrapper(*args, **kwargs) -> JSONType:
            resp = func(*args, **kwargs)
            rv = resp.json()
            for p in path.split("."):
                if p not in rv:
                    raise KeyError(f"The path '{path}' can't find in dict")
                rv = rv.get(p)
            return rv

        return wrapper

    return decorator
