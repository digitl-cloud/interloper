"""MCP server factory: MCPServer wired with bearer-token auth and the toolkit's tools."""

from __future__ import annotations

from importlib.metadata import version
from typing import TYPE_CHECKING, Any

from interloper_db import Audience, Store
from mcp.server.auth.settings import AuthSettings as McpAuthSettings
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import Icon

from interloper_mcp.auth import PatVerifier
from interloper_mcp.settings import McpSettings
from interloper_mcp.tools import register_tools

if TYPE_CHECKING:
    from interloper.settings import ServerSettings

SERVER_NAME = "interloper"
SERVER_TITLE = "Interloper"

INSTRUCTIONS = (
    "Access to an interloper deployment: the catalog of available component "
    "definitions, the organisation's collection (sources, connections, "
    "destinations, jobs), asset lineage, run and backfill monitoring, "
    "analytics (job health, run statistics, coverage, error breakdowns), and, for "
    "users holding the editor role, the writes: editing components, creating "
    "sources and jobs, toggling, triggering, retrying and canceling runs and "
    "backfills. Connections are set up in the app; request_connection_setup "
    "hands the user the link. Recap a write and get the user's explicit "
    "confirmation before calling it. Every tool acts in one organisation, "
    "named by its `organisation` argument (an id from list_organisations), "
    "which may be left out when the user belongs to exactly one."
)


def http_options(settings: McpSettings, *, boundary: ServerSettings | None = None) -> dict[str, Any]:
    """Options the streamable HTTP transport is served with.

    Passed to ``streamable_http_app()`` by the entry point and the tests alike,
    so the app a test drives is the one production serves.

    Args:
        settings: The MCP settings (host).
        boundary: While login is off, the server settings naming the hosts the
            platform is reached at and its own origin: a request to another
            host, or from another site's page, is refused, as the API refuses
            it. ``None`` while login is on, when every request authenticates.

    Returns:
        The keyword arguments for the SDK's streamable HTTP entry points.
    """
    options: dict[str, Any] = {"host": settings.host, "stateless_http": True}
    if boundary is not None:
        hosts = [f"[{host}]" if ":" in host else host for host in sorted(boundary.hosts)]
        options["transport_security"] = TransportSecuritySettings(
            allowed_hosts=[pattern for host in hosts for pattern in (host, f"{host}:*")],
            allowed_origins=[boundary.origin],
        )
    return options


def create_mcp_server(public_url: str, store: Store | None = None) -> MCPServer:
    """Build the MCP server.

    The server introduces itself to clients with its title, version, the app's
    URL and the app's icon, all from the app's public URL. The
    protected-resource metadata names the interloper authorization server,
    served at that same URL, as the issuer of the tokens the server accepts,
    and the MCP endpoint under it as the resource they are issued for, which
    the authorization server derives the same way.

    Args:
        public_url: The app's public base URL (``server.public_url``).
        store: When provided, requests authenticate with bearer tokens
            against this store (the streamable HTTP mode). ``None`` builds an
            unauthenticated server, whose user is seeded once at startup
            instead: the stdio token's holder, or the local developer while
            login is off.

    Returns:
        The configured server with the tools registered.
    """
    auth_kwargs: dict = {}
    if store is not None:
        # The endpoint's URL (https://host/mcp) is the RFC 9728 resource, which puts the
        # metadata at /.well-known/oauth-protected-resource/mcp.
        # Strings, not AnyHttpUrl instances: the SDK's settings model keeps a path-less URL
        # as given only when it validates the string itself, and the issuer must match the
        # authorization server's own metadata exactly (RFC 8414 section 3.3).
        auth_kwargs = {
            "token_verifier": PatVerifier(store),
            "auth": McpAuthSettings.model_validate(
                {
                    "issuer_url": public_url,
                    "resource_server_url": Audience.MCP.resource_url(public_url),
                    "validate_token_resource": False,
                }
            ),
        }

    mcp = MCPServer(
        SERVER_NAME,
        title=SERVER_TITLE,
        instructions=INSTRUCTIONS,
        website_url=public_url,
        icons=[Icon(src=f"{public_url}/icon.svg", mime_type="image/svg+xml", sizes=["any"])],
        version=version("interloper-mcp"),
        **auth_kwargs,
    )
    register_tools(mcp)
    return mcp
