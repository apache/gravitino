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

import logging
from decimal import Decimal
from typing import Optional
from urllib.parse import quote

import simplejson

from mcp_server.client.plain.exception import GravitinoException


def encode_path_segment(segment: str) -> str:
    """Validate and URL-encode a single REST path segment."""
    segment = str(segment)
    # HTTP clients normalize dot segments, which can target another resource.
    if segment in ("", ".", ".."):
        raise ValueError("REST path names must not be empty, '.' or '..'")
    return quote(segment, safe="")


def extract_content_from_response(response, field: str, default="") -> str:
    response_json = response_content(response)
    return simplejson.dumps(response_json.get(field, default), use_decimal=True)


def extract_list_from_response(response, field: str) -> str:
    """Extract a required JSON array without rounding fractional numbers.

    Propagate server errors and reject malformed envelopes instead of returning
    an empty result for a failed discovery request.
    """
    try:
        payload = simplejson.loads(response.content, use_decimal=True)
    except (simplejson.JSONDecodeError, UnicodeDecodeError) as exc:
        response.raise_for_status()
        raise GravitinoException(
            "Invalid Gravitino response: invalid JSON"
        ) from exc
    if isinstance(payload, dict):
        _handle_gravitino_exception(payload, status_code=response.status_code)
    response.raise_for_status()
    if not isinstance(payload, dict) or "code" not in payload:
        raise GravitinoException("Invalid Gravitino response: missing code")
    return simplejson.dumps(required_array(payload, field), use_decimal=True)


def required_array(payload: dict, field: str) -> list:
    """Read an array, distinguishing an empty result from an invalid response."""
    value = payload.get(field)
    if not isinstance(value, list):
        raise GravitinoException(
            f"Invalid Gravitino response: {field} must be a JSON array"
        )
    return value


def extract_response(response) -> str:
    response_json = response_content(response)
    return simplejson.dumps(response_json, use_decimal=True)


def response_content(response):
    """Parse a Gravitino response, preserving server errors and decimal values."""
    try:
        content = response.json(parse_float=Decimal)
    except ValueError as exc:
        response.raise_for_status()
        raise GravitinoException(
            "Invalid Gravitino response: invalid JSON"
        ) from exc

    if isinstance(content, dict):
        _handle_gravitino_exception(content, status_code=response.status_code)
    if not response.is_success:
        response.raise_for_status()
    return content


def _handle_gravitino_exception(
    response: dict, status_code: Optional[int] = None
):
    error_code = response.get("code", 0)
    if error_code != 0:
        t = response.get("type", "")
        message = response.get("message", "")
        error_message = f"Error code: {error_code}, Error type: {t}, Error message: {message}"
        logging.warning(error_message)
        raise GravitinoException(
            error_message,
            status_code=status_code,
            error_code=error_code if isinstance(error_code, int) else None,
            error_type=str(t) if t is not None else "",
        )
