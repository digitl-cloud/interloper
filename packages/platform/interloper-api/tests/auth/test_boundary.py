"""Tests for ``interloper_api.auth.boundary``: what reaches a platform whose login is off."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from interloper.settings import ServerSettings
from starlette.websockets import WebSocketDisconnect

from interloper_api.auth import NetworkBoundary

# The test client names its own host in a socket's URL unless it is given whole.
SOCKET = "ws://127.0.0.1:3000/api/ws"
SERVER = ServerSettings(external_url="https://interloper.example.com", internal_url="http://interloper-api:3000")


def _client(base_url: str = "http://127.0.0.1:3000") -> TestClient:
    app = FastAPI()
    app.add_api_route("/api/thing", lambda: {"read": True}, methods=["GET"])
    app.add_api_route("/api/thing", lambda: {"written": True}, methods=["POST"])

    @app.websocket("/api/ws")
    async def socket(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("hello")
        await websocket.close()

    app.add_middleware(NetworkBoundary, server=SERVER)
    return TestClient(app, base_url=base_url)


def test_the_application_starts_and_stops_through_it() -> None:
    started: list[bool] = []

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        started.append(True)
        yield

    app = FastAPI(lifespan=lifespan)
    app.add_middleware(NetworkBoundary, server=SERVER)

    with TestClient(app, base_url="http://127.0.0.1:3000"):
        assert started == [True]


class TestHosts:
    @pytest.mark.parametrize(
        "base_url",
        [
            "http://127.0.0.1:3000",
            "http://localhost:3100",
            "http://[::1]:3000",
            "https://interloper.example.com",
            "http://interloper-api:3000",
        ],
    )
    def test_the_loopback_and_the_hosts_the_server_settings_name_are_answered(self, base_url: str) -> None:
        assert _client(base_url).get("/api/thing").json() == {"read": True}

    def test_any_other_host_is_refused(self) -> None:
        # A name rebound to the platform's address reaches it carrying its own host.
        response = _client("http://rebound.attacker.example").get("/api/thing")

        assert response.status_code == 403
        assert "rebound.attacker.example" in response.text

    def test_a_socket_to_another_host_is_closed(self) -> None:
        with (
            pytest.raises(WebSocketDisconnect),
            _client().websocket_connect("ws://rebound.attacker.example/api/ws"),
        ):
            pass


class TestOrigins:
    def test_a_write_from_no_page_passes(self) -> None:
        assert _client().post("/api/thing").json() == {"written": True}

    @pytest.mark.parametrize("origin", ["http://127.0.0.1:3000", "https://interloper.example.com"])
    def test_a_write_from_the_apps_own_origin_passes(self, origin: str) -> None:
        assert _client().post("/api/thing", headers={"Origin": origin}).json() == {"written": True}

    def test_a_write_from_another_site_is_refused(self) -> None:
        response = _client().post("/api/thing", headers={"Origin": "https://attacker.example"})

        assert response.status_code == 403
        assert "attacker.example" in response.text

    def test_a_write_from_another_port_of_the_loopback_is_another_site(self) -> None:
        response = _client().post("/api/thing", headers={"Origin": "http://127.0.0.1:8080"})

        assert response.status_code == 403

    def test_a_read_from_another_site_passes_as_the_browser_keeps_its_answer_from_it(self) -> None:
        response = _client().get("/api/thing", headers={"Origin": "https://attacker.example"})

        assert response.json() == {"read": True}

    def test_a_socket_from_the_apps_own_origin_opens(self) -> None:
        with _client().websocket_connect(SOCKET, headers={"Origin": "http://127.0.0.1:3000"}) as socket:
            assert socket.receive_text() == "hello"

    def test_a_socket_from_another_site_is_closed(self) -> None:
        # A socket is not covered by the same-origin policy: without the check, any page could listen.
        with (
            pytest.raises(WebSocketDisconnect),
            _client().websocket_connect(SOCKET, headers={"Origin": "https://attacker.example"}),
        ):
            pass
