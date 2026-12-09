"""Tests for ``interloper_mcp.server``: how the server introduces itself to a client, and what reaches it.

Authentication and the protected-resource metadata are covered in
``tests/test_auth.py``, the tools in ``tests/test_tools.py``.
"""

from __future__ import annotations

from importlib.metadata import version
from typing import Any

import httpx2
import interloper as il
import pytest
from interloper.settings import ServerSettings
from interloper_db import Store
from interloper_db.settings import EncryptionSettings
from mcp import Client, MCPError
from mcp.client import ClientRequestContext
from mcp.server.mcpserver import MCPServer
from mcp.types import ElicitRequestParams, ElicitResult, Icon, InputRequiredResult, TextContent

from interloper_mcp.context import init_context, set_static_user
from interloper_mcp.server import create_mcp_server, http_options
from interloper_mcp.settings import McpSettings

INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}},
}
HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
SERVER = ServerSettings(external_url="https://interloper.example.com")


async def test_the_server_introduces_itself_with_the_apps_title_url_and_icon():
    server = create_mcp_server("https://app.example.com")

    async with Client(server) as client:
        info = client.server_info

    assert info is not None
    assert info.name == "interloper"
    assert info.title == "Interloper"
    assert info.version == version("interloper-mcp")
    assert info.website_url == "https://app.example.com"
    assert info.icons == [Icon(src="https://app.example.com/icon.svg", mime_type="image/svg+xml", sizes=["any"])]


async def _initialize(boundary: ServerSettings | None, base_url: str, origin: str | None = None) -> int:
    app = create_mcp_server("https://interloper.example.com").streamable_http_app(
        **http_options(McpSettings(), boundary=boundary)
    )
    headers = HEADERS if origin is None else {**HEADERS, "Origin": origin}
    transport = httpx2.ASGITransport(app=app)
    async with app.router.lifespan_context(app), httpx2.AsyncClient(transport=transport, base_url=base_url) as client:
        return (await client.post("/mcp", json=INITIALIZE, headers=headers)).status_code


class TestBoundary:
    """While login is off, the server answers only the hosts the server settings name, and no other site."""

    @pytest.mark.parametrize(
        "base_url",
        ["http://127.0.0.1:3001", "http://localhost:3001", "http://[::1]:3001", "https://interloper.example.com"],
    )
    async def test_the_loopback_and_the_servers_hosts_are_answered(self, base_url: str) -> None:
        assert await _initialize(SERVER, base_url) == 200

    async def test_another_host_is_refused(self) -> None:
        assert await _initialize(SERVER, "http://rebound.attacker.example:3001") == 421

    async def test_another_sites_page_is_refused(self) -> None:
        assert await _initialize(SERVER, "http://127.0.0.1:3001", origin="https://attacker.example") == 403

    async def test_the_apps_own_page_passes(self) -> None:
        assert await _initialize(SERVER, "http://127.0.0.1:3001", origin="https://interloper.example.com") == 200

    async def test_with_login_on_no_boundary_is_drawn(self) -> None:
        assert await _initialize(None, "http://rebound.attacker.example:3001") == 200


SETUP = {"connection_key": "setup_connection"}


async def _decline(context: ClientRequestContext, params: ElicitRequestParams) -> ElicitResult:
    return ElicitResult(action="decline")


def _setup_server(store: Store, catalog: il.Catalog, seeded: dict) -> MCPServer:
    init_context(store, catalog)
    set_static_user(store.profiles.get(seeded["profile"].id))
    return create_mcp_server("https://app.example.com")


async def _first_round(server: MCPServer) -> str:
    async with _client(server) as client:
        first = await client.session.call_tool("request_connection_setup", SETUP, allow_input_required=True)
    assert isinstance(first, InputRequiredResult) and first.request_state
    return first.request_state


def _client(server: MCPServer) -> Client:
    return Client(server, mode="2026-07-28", elicitation_callback=_decline)


async def _retry(client: Client, request_state: str) -> Any:
    return await client.session.call_tool(
        "request_connection_setup",
        SETUP,
        input_responses={"setup": ElicitResult(action="accept")},
        request_state=request_state,
        allow_input_required=True,
    )


async def test_a_tampered_request_state_is_refused(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str
):
    server = _setup_server(store, setup_catalog, seeded)
    state = await _first_round(server)
    middle = len(state) // 2
    tampered = state[:middle] + ("B" if state[middle] == "A" else "A") + state[middle + 1 :]

    async with _client(server) as client:
        with pytest.raises(MCPError, match="requestState"):
            await _retry(client, tampered)


async def test_request_state_opens_on_another_replica(
    store: Store, setup_catalog: il.Catalog, seeded: dict, external_url: str, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("INTERLOPER_ENCRYPTION_KEY", "replica-shared-key")
    EncryptionSettings.clear_active()
    try:
        state = await _first_round(_setup_server(store, setup_catalog, seeded))
        async with _client(_setup_server(store, setup_catalog, seeded)) as client:
            retried = await _retry(client, state)
    finally:
        EncryptionSettings.clear_active()

    assert not isinstance(retried, InputRequiredResult) and not retried.is_error
    assert (retried.structured_content or {})["result"]["created"] is False


async def test_rejected_arguments_never_echo_their_values():
    server = create_mcp_server("https://app.example.com")
    as_object = {"connection_key": "c", "instances": {"name": "Main", "config": {"token": "sentinel-9f2c"}}}
    as_string = {"connection_key": "c", "instances": ["sentinel-7d1e"]}

    async with Client(server) as client:
        results = [await client.call_tool("create_connections", arguments) for arguments in (as_object, as_string)]

    texts = [content.text for result in results for content in result.content if isinstance(content, TextContent)]
    assert all(result.is_error for result in results)
    assert all("instances" in text for text in texts)
    assert not any("sentinel" in text for text in texts)
