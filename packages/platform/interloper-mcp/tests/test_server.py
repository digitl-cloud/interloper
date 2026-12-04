"""Tests for ``interloper_mcp.server``: how the server introduces itself to a client, and what reaches it.

Authentication and the protected-resource metadata are covered in
``tests/test_auth.py``, the tools in ``tests/test_tools.py``.
"""

from __future__ import annotations

from importlib.metadata import version

import httpx2
import pytest
from interloper.settings import ServerSettings
from mcp import Client
from mcp.types import Icon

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
