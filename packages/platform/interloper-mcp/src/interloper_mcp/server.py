"""MCP server factory: MCPServer wired with bearer-token auth and the toolkit's tools."""

from __future__ import annotations

import hashlib
import hmac
from importlib.metadata import version
from typing import TYPE_CHECKING, Any

from interloper_db import Audience, Store
from interloper_db.settings import EncryptionSettings
from mcp.server.auth.settings import AuthSettings as McpAuthSettings
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError, UnexpectedToolError
from mcp.server.request_state import RequestStateSecurity
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, Icon, InputRequiredResult
from pydantic import ValidationError

from interloper_mcp.auth import PatVerifier
from interloper_mcp.settings import McpSettings
from interloper_mcp.tools import register_tools

if TYPE_CHECKING:
    from interloper.settings import ServerSettings

SERVER_NAME = "interloper"
SERVER_TITLE = "Interloper"

REQUEST_STATE_TTL = 3600
"""Seconds a tool's request state stays valid: as long as a user may keep the connection form open."""

INSTRUCTIONS = (
    "Access to an interloper deployment: the catalog of available component "
    "definitions, the organisation's collection (sources, connections, "
    "destinations, jobs), asset lineage, run and backfill monitoring, "
    "analytics (job health, run statistics, coverage, error breakdowns), and, for "
    "users holding the editor role, the writes: editing components, creating "
    "sources and jobs, toggling, triggering, retrying and canceling runs and "
    "backfills. To get a connection's credentials from the user, call "
    "request_connection_setup, which opens the app's secure form; "
    "create_connections takes credentials already in the conversation, such as "
    "several read from a secret store. Recap a write and get the user's explicit "
    "confirmation before calling it. Every tool acts in one organisation, "
    "named by its `organisation` argument (an id from list_organisations), "
    "which may be left out when the user belongs to exactly one."
)


class InterloperServer(MCPServer):
    """The SDK's server, whose refusal of a tool's arguments names what is wrong but never the values given.

    Those values may be credentials (``create_connections`` takes them), and
    the SDK's own refusal quotes them.
    """

    async def call_tool(
        self, name: str, arguments: dict[str, Any], context: Context | None = None
    ) -> CallToolResult | InputRequiredResult:
        """Call a tool by name with arguments.

        Args:
            name: The tool's name.
            arguments: The arguments the client sent.
            context: The request's context, ``None`` outside of one.

        Returns:
            The tool's result, or the input it still needs.

        Raises:
            ToolError: As the SDK raises it, except that a refusal of the
                arguments names each field and what is wrong with it, without
                the value.
        """
        try:
            return await super().call_tool(name, arguments, context)
        except ToolError as error:
            invalid = error.__cause__
            if isinstance(error, UnexpectedToolError) or not isinstance(invalid, ValidationError):
                raise
            problems = "; ".join(
                f"{'.'.join(str(part) for part in problem['loc'])}: {problem['msg']}"
                for problem in invalid.errors(include_url=False, include_input=False)
            )
            raise ToolError(f"Error executing tool {name}: {problems}") from invalid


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


def request_state_security() -> RequestStateSecurity:
    """How the server seals the state a tool's input request carries.

    The key is derived from the encryption key, so every replica opens state
    another one sealed. Without one, the key is this process's own.

    Returns:
        The policy, valid for ``REQUEST_STATE_TTL`` seconds.
    """
    key = EncryptionSettings.get().key
    if not key:
        return RequestStateSecurity.ephemeral(ttl=REQUEST_STATE_TTL)
    derived = hmac.new(key.encode(), b"interloper/mcp/request-state", hashlib.sha256).digest()
    return RequestStateSecurity(keys=[derived], ttl=REQUEST_STATE_TTL)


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

    mcp = InterloperServer(
        SERVER_NAME,
        title=SERVER_TITLE,
        instructions=INSTRUCTIONS,
        website_url=public_url,
        icons=[Icon(src=f"{public_url}/icon.svg", mime_type="image/svg+xml", sizes=["any"])],
        version=version("interloper-mcp"),
        request_state_security=request_state_security(),
        **auth_kwargs,
    )
    register_tools(mcp)
    return mcp
