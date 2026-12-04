"""Tests for ``interloper_mcp.main``."""

from __future__ import annotations

import sys
from types import SimpleNamespace
from typing import Any

import pytest
from interloper.settings import LogSettings, ServerSettings
from interloper_db.settings import AuthSettings

from interloper_mcp import main as main_module

DEVELOPER = SimpleNamespace(email="developer@local.invalid")
HOLDER = SimpleNamespace(email="holder@example.com")


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Stub what serving needs, recording how the console was set up and what was served.

    Login is on unless a test turns it off.

    Args:
        monkeypatch: Fixture used to swap the collaborators.

    Returns:
        The console's settings, what was served, the store the server
        authenticates requests against, the boundary it guards and the user
        fixed at startup.
    """
    recorded: dict[str, Any] = {}
    store = SimpleNamespace(
        profiles=SimpleNamespace(local_developer=lambda: DEVELOPER),
        tokens=SimpleNamespace(resolve=lambda token, audience: (HOLDER, None) if token == "ilp_holder" else None),
    )
    AuthSettings.activate(AuthSettings(enabled=True))

    class FakeServer:
        def streamable_http_app(self, **kwargs: Any) -> str:
            return "streamable-http app"

        def run(self, transport: str) -> None:
            recorded["served"] = transport

    def serve(app: str, **kwargs: Any) -> None:
        recorded["served"] = app
        recorded["uvicorn"] = kwargs

    monkeypatch.setattr(sys, "argv", ["interloper-mcp"])
    monkeypatch.setattr(main_module.Catalog, "from_settings", classmethod(lambda cls: main_module.Catalog()))
    monkeypatch.setattr(main_module.Store, "from_settings", classmethod(lambda cls, catalog=None: store))
    monkeypatch.setattr(main_module, "init_context", lambda store, catalog: None)
    monkeypatch.setattr(main_module, "set_static_user", lambda user: recorded.update(user=user))
    monkeypatch.setattr(
        main_module, "create_mcp_server", lambda public_url, store: recorded.update(store=store) or FakeServer()
    )
    monkeypatch.setattr(
        main_module, "http_options", lambda settings, boundary=None: recorded.update(boundary=boundary) or {}
    )
    monkeypatch.setattr(main_module.uvicorn, "run", serve)
    monkeypatch.setattr(
        main_module, "configure_console_logging", lambda **kwargs: recorded.update(log_format=kwargs["log_format"])
    )
    return recorded


def test_the_server_logs_in_the_one_console_format(served: dict[str, Any]) -> None:
    main_module.main()

    assert (served["log_format"], served["served"]) == ("text", "streamable-http app")


def test_uvicorn_adds_no_handler_or_access_line_of_its_own(served: dict[str, Any]) -> None:
    """Uvicorn's loggers follow the console's rule, so JSON logs hold no plain text line per request."""
    main_module.main()

    assert {name: served["uvicorn"][name] for name in ("log_config", "log_level", "access_log")} == {
        "log_config": None,
        "log_level": None,
        "access_log": False,
    }


def test_the_server_logs_json_when_the_settings_ask(served: dict[str, Any]) -> None:
    LogSettings.activate(LogSettings(format="json"))

    main_module.main()

    assert served["log_format"] == "json"


def test_with_login_on_each_request_authenticates_and_no_boundary_is_drawn(served: dict[str, Any]) -> None:
    main_module.main()

    assert served["store"] is not None
    assert served["boundary"] is None
    assert "user" not in served


def test_with_login_off_every_call_is_the_local_developer_within_the_servers_hosts(served: dict[str, Any]) -> None:
    AuthSettings.activate(AuthSettings(enabled=False))

    main_module.main()

    assert served["user"] is DEVELOPER
    assert served["store"] is None
    assert served["boundary"] is ServerSettings.get()


def test_over_stdio_with_login_on_every_call_is_the_token_holder(
    served: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys, "argv", ["interloper-mcp", "--transport", "stdio"])
    monkeypatch.setenv("INTERLOPER_MCP_TOKEN", "ilp_holder")

    main_module.main()

    assert served["user"] is HOLDER
    assert served["store"] is None
    assert served["served"] == "stdio"
