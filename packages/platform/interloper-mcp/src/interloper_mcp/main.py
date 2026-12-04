"""Console entry point for the interloper MCP server."""

from __future__ import annotations

import argparse
import logging

import uvicorn
from interloper.catalog import Catalog
from interloper.cli.console import configure_console_logging
from interloper.settings import LogSettings, ServerSettings
from interloper_db import Audience, Profile, Store
from interloper_db.settings import AuthSettings

from interloper_mcp.context import init_context, set_static_user
from interloper_mcp.server import create_mcp_server, http_options
from interloper_mcp.settings import McpSettings

logger = logging.getLogger(__name__)


def main() -> None:
    """Run the MCP server on the selected transport."""
    parser = argparse.ArgumentParser(prog="interloper-mcp", description="Interloper MCP server")
    parser.add_argument(
        "--transport",
        choices=["streamable-http", "stdio"],
        default="streamable-http",
        help="streamable-http serves bearer-authenticated HTTP (default); stdio authenticates once at startup; "
        "with login off (auth.enabled), both act as the local developer",
    )
    parser.add_argument("--host", default=None, help="Bind host (overrides INTERLOPER_MCP_HOST)")
    parser.add_argument("--port", type=int, default=None, help="Bind port (overrides INTERLOPER_MCP_PORT)")
    args = parser.parse_args()

    configure_console_logging(log_format=LogSettings.get().format)

    mcp_settings = McpSettings.get()
    if args.host is not None:
        mcp_settings.host = args.host
    if args.port is not None:
        mcp_settings.port = args.port
    server = ServerSettings.get()
    login_enabled = AuthSettings.get().enabled

    catalog = Catalog.from_settings()
    store = Store.from_settings(catalog=catalog)
    init_context(store, catalog)
    user = _static_user(store, args.transport, mcp_settings.token, login_enabled=login_enabled)
    if user is not None:
        set_static_user(user)
    mcp = create_mcp_server(server.public_url, store=None if user else store)

    if args.transport == "stdio":
        mcp.run(transport="stdio")
    else:
        logger.info("Serving streamable HTTP on %s:%s/mcp", mcp_settings.host, mcp_settings.port)
        # Served here rather than by the SDK's runner, whose uvicorn logs in its own format beside the console's.
        uvicorn.run(
            mcp.streamable_http_app(**http_options(mcp_settings, boundary=None if login_enabled else server)),
            host=mcp_settings.host,
            port=mcp_settings.port,
            log_config=None,
            log_level=None,
            access_log=False,
        )


def _static_user(store: Store, transport: str, token: str, *, login_enabled: bool) -> Profile | None:
    """The user every tool call runs as, when one is fixed at startup.

    Args:
        store: The Store the user is read from.
        transport: ``stdio`` or ``streamable-http``.
        token: Raw personal access token the stdio transport authenticates
            with (``INTERLOPER_MCP_TOKEN``), or empty.
        login_enabled: Whether login is on (``auth.enabled``).

    Returns:
        The local developer while login is off; the stdio token's holder; or
        ``None`` over HTTP with login on, where each request's bearer token
        names its user.
    """
    if not login_enabled:
        return store.profiles.local_developer()
    if transport == "stdio":
        return _resolve_stdio_user(store, token)
    return None


def _resolve_stdio_user(store: Store, token: str) -> Profile:
    """Resolve the user the stdio transport runs as, from its token.

    Args:
        store: The Store to resolve the token against.
        token: Raw personal access token (``INTERLOPER_MCP_TOKEN``), or empty.

    Returns:
        The token's holder; each tool call names the organisation it acts in.

    Raises:
        SystemExit: If the token is missing, invalid, expired or revoked.
    """
    if not token:
        raise SystemExit("stdio transport needs INTERLOPER_MCP_TOKEN")
    resolved = store.tokens.resolve(token, Audience.MCP)
    if resolved is None:
        raise SystemExit("INTERLOPER_MCP_TOKEN is invalid, expired, or revoked")
    profile, _ = resolved
    logger.info("Authenticated as %s", profile.email)
    return profile


if __name__ == "__main__":
    main()
