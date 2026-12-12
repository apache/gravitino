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

import argparse
import logging
import math
import os

from mcp_server.core.setting import DefaultSetting, Setting
from mcp_server.server import (
    GravitinoMCPServer,
    log_metalake_policy,
    log_service_identity_fallback_policy,
)
from mcp_server.tools import SUPPORTED_TOOL_TAGS


def _env_truthy(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes")


def do_main():
    args = _parse_args()
    setting = Setting(
        metalake=args.metalake,
        gravitino_read_timeout=args.gravitino_read_timeout,
        gravitino_uri=args.gravitino_uri,
        tags=args.include_tool_tags,
        transport=args.transport,
        mcp_url=args.mcp_url,
        token=args.token,
        tls_cert=args.tls_cert,
        tls_key=args.tls_key,
        oauth_token_endpoint=args.oauth_token_endpoint,
        oauth_client_id=args.oauth_client_id,
        oauth_client_secret=args.oauth_client_secret,
        oauth_scope=args.oauth_scope,
        kerberos_principal=args.kerberos_principal,
        kerberos_keytab=args.kerberos_keytab,
        kerberos_spn=args.kerberos_spn,
        kerberos_ccache=args.kerberos_ccache,
        no_service_identity_fallback=args.no_service_identity_fallback,
    )
    _init_logging(setting)
    try:
        setting.validate_oauth()
        setting.validate_kerberos()
    except ValueError as exc:
        logging.error("%s", exc)
        raise SystemExit(1) from None
    log_metalake_policy(setting)
    log_service_identity_fallback_policy(setting)
    logging.info("Gravitino MCP server setting: %s", setting)
    server = GravitinoMCPServer(setting)
    server.run()


def _init_logging(setting: Setting):
    logging.basicConfig(
        filename="gravitino-mcp.log",
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # Separate file handler for structured audit records (one JSON line per entry).
    audit_handler = logging.FileHandler("gravitino-mcp-audit.log")
    audit_handler.setLevel(logging.INFO)
    audit_handler.setFormatter(logging.Formatter("%(message)s"))
    logging.getLogger("gravitino.mcp.audit").addHandler(audit_handler)
    logging.getLogger("gravitino.mcp.audit").propagate = False


def _comma_separated_set(value) -> set:
    if not value:
        return set()
    return set(item.strip() for item in value.split(",") if item.strip())


def _positive_timeout(value):
    try:
        timeout = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "timeout must be a finite positive number"
        ) from exc
    if not math.isfinite(timeout) or timeout <= 0:
        raise argparse.ArgumentTypeError(
            "timeout must be a finite positive number"
        )
    return timeout


def _parse_args():
    parser = argparse.ArgumentParser(
        description="Gravitino Mcp server",
        epilog="Example: uv run mcp_server --metalake test --gravitino-uri http://127.0.0.1:8090",
    )

    parser.add_argument(
        "--metalake",
        type=str,
        default="",
        help="Default Gravitino metalake name, used by any tool call that "
        "does not name one itself via its 'metalake' argument. Optional: a "
        "server with no default serves whichever metalake each call names.",
    )
    parser.add_argument(
        "--gravitino-uri",
        type=str,
        default=DefaultSetting.default_gravitino_uri,
        help=f"The uri of Gravitino server. (default: {DefaultSetting.default_gravitino_uri})",
    )

    parser.add_argument(
        "--gravitino-read-timeout",
        type=_positive_timeout,
        default=os.environ.get("GRAVITINO_READ_TIMEOUT", "60"),
        help="Gravitino response read timeout in seconds (default: 60). "
        "Can also be set with GRAVITINO_READ_TIMEOUT. Must be finite and positive.",
    )

    parser.add_argument(
        "--include-tool-tags",
        type=_comma_separated_set,
        default=set(),
        help="The tool tags to include, separated by commas, support tags:"
        f"[{', '.join(sorted(SUPPORTED_TOOL_TAGS))}]. default: empty, "
        "all tools will be included.",
    )

    parser.add_argument(
        "--transport",
        type=str,
        choices=["stdio", "http", "streamable-http"],
        default=DefaultSetting.default_transport,
        help="Transport protocol type: stdio (local), http / streamable-http "
        "(networked Streamable HTTP; the two names are equivalent). "
        f"(default: {DefaultSetting.default_transport})",
    )

    parser.add_argument(
        "--mcp-url",
        type=str,
        default=DefaultSetting.default_mcp_url,
        help="The url of MCP server if using http transport, http:// or https://. "
        f"(default: {DefaultSetting.default_mcp_url})",
    )

    parser.add_argument(
        "--token",
        type=str,
        default=os.environ.get("GRAVITINO_TOKEN", ""),
        help="Static credential used as the Authorization header when "
        "authenticating to Gravitino. A bare token is treated as an OAuth2 Bearer "
        "token; a value containing a valid scheme and credential, such as "
        "'Basic <base64>', is sent as an Authorization credential. In stdio mode "
        "it is sent on every request; in HTTP mode it is only the fallback when an "
        "incoming request carries no Authorization header "
        "(per-request identity takes priority). "
        "Can also be set via the GRAVITINO_TOKEN environment variable. "
        "When omitted, requests are sent without authentication. "
        "Takes precedence over OAuth client-credentials flags.",
    )

    parser.add_argument(
        "--oauth-token-endpoint",
        type=str,
        default=os.environ.get("GRAVITINO_OAUTH_TOKEN_ENDPOINT", ""),
        help="OAuth2 token endpoint for client-credentials (service identity). "
        "Requires --oauth-client-id and --oauth-client-secret. "
        "Can also be set via GRAVITINO_OAUTH_TOKEN_ENDPOINT.",
    )
    parser.add_argument(
        "--oauth-client-id",
        type=str,
        default=os.environ.get("GRAVITINO_OAUTH_CLIENT_ID", ""),
        help="OAuth2 client id for client-credentials. "
        "Can also be set via GRAVITINO_OAUTH_CLIENT_ID.",
    )
    parser.add_argument(
        "--oauth-client-secret",
        type=str,
        default=os.environ.get("GRAVITINO_OAUTH_CLIENT_SECRET", ""),
        help="OAuth2 client secret for client-credentials. "
        "Can also be set via GRAVITINO_OAUTH_CLIENT_SECRET.",
    )
    parser.add_argument(
        "--oauth-scope",
        type=str,
        default=os.environ.get("GRAVITINO_OAUTH_SCOPE", ""),
        help="Optional OAuth2 scope for client-credentials. "
        "Can also be set via GRAVITINO_OAUTH_SCOPE.",
    )

    parser.add_argument(
        "--kerberos-principal",
        type=str,
        default=os.environ.get("GRAVITINO_KERBEROS_PRINCIPAL", ""),
        help="Kerberos principal used to authenticate to Gravitino, including "
        "the realm, for example hadoop/host@EXAMPLE.COM. Requires a reachable "
        "KDC (krb5.conf) and either a keytab or an existing credential cache. "
        "Ignored when --token is set. "
        "Can also be set via GRAVITINO_KERBEROS_PRINCIPAL.",
    )
    parser.add_argument(
        "--kerberos-keytab",
        type=str,
        default=os.environ.get("GRAVITINO_KERBEROS_KEYTAB", ""),
        help="Keytab holding --kerberos-principal. When omitted, the process "
        "credential cache (KRB5CCNAME) is used. "
        "Can also be set via GRAVITINO_KERBEROS_KEYTAB.",
    )
    parser.add_argument(
        "--kerberos-spn",
        type=str,
        default=os.environ.get("GRAVITINO_KERBEROS_SPN", ""),
        help="Gravitino service principal to request tickets for, for example "
        "HTTP/gravitino.example.com@EXAMPLE.COM. Defaults to "
        "HTTP/<host of --gravitino-uri>@<realm of --kerberos-principal>; set "
        "it explicitly when --gravitino-uri uses an IP address. "
        "Can also be set via GRAVITINO_KERBEROS_SPN.",
    )
    parser.add_argument(
        "--kerberos-ccache",
        type=str,
        default=os.environ.get("GRAVITINO_KERBEROS_CCACHE", ""),
        help="Credential-cache location for the TGT obtained from the keytab. "
        "Can also be set via GRAVITINO_KERBEROS_CCACHE.",
    )

    parser.add_argument(
        "--no-service-identity-fallback",
        action="store_true",
        default=_env_truthy("GRAVITINO_NO_SERVICE_IDENTITY_FALLBACK"),
        help="HTTP only: reject incoming requests that omit Authorization "
        "when OAuth client-credentials, Kerberos or --token is configured, "
        "instead of using the service identity. Ignored for stdio transport. "
        "Can also be enabled via GRAVITINO_NO_SERVICE_IDENTITY_FALLBACK.",
    )

    parser.add_argument(
        "--tls-cert",
        type=str,
        default="",
        help="Path to the TLS certificate (PEM) for serving the HTTP endpoint "
        "over HTTPS. Requires --tls-key. When omitted, the endpoint serves plain HTTP.",
    )

    parser.add_argument(
        "--tls-key",
        type=str,
        default="",
        help="Path to the TLS private key (PEM) for serving the HTTP endpoint "
        "over HTTPS. Requires --tls-cert.",
    )

    args = parser.parse_args()
    return args


if __name__ == "__main__":
    do_main()
