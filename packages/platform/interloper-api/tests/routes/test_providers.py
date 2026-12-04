"""Tests for ``interloper_api.routes.providers``: the vendor providers a connection authorizes against.

Providers come from the core registry (``interloper.oauth``); connector
OAuth *app* credentials are read at the route level from provider-scoped
environment variables (``INTERLOPER_<PROVIDER>_CLIENT_ID`` / ``_CLIENT_SECRET``, and
``_REDIRECT_URI`` over the app's callback page).  These tests cover that resolution, the public
``/providers`` endpoint, and the token exchange route; the per-provider
request shapes are the providers' own behavior, tested in core.
"""

from __future__ import annotations

import json
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import httpx2
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from interloper.oauth import PROVIDERS
from interloper.settings import ServerSettings

from interloper_api.app import install_error_handlers
from interloper_api.auth import Login
from interloper_api.dependencies import get_caller, get_login, get_settings, get_store
from interloper_api.routes import providers as providers_module

_LOGIN = Login([], encryption_key="key-material", cookie_secure=True, session_expiry=timedelta(days=30))

_SUFFIXES = ("CLIENT_ID", "CLIENT_SECRET", "REDIRECT_URI")
_SETTINGS = SimpleNamespace(server=ServerSettings(external_url="https://app.example.com"))


@pytest.fixture(autouse=True)
def _clean_oauth_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate tests from ambient / .env connector OAuth variables."""
    for key in dict(PROVIDERS.items()):
        for suffix in _SUFFIXES:
            monkeypatch.delenv(f"INTERLOPER_{key.upper()}_{suffix}", raising=False)


def _configure(monkeypatch: pytest.MonkeyPatch, provider: str, **vals: str) -> None:
    for suffix, val in vals.items():
        monkeypatch.setenv(f"INTERLOPER_{provider.upper()}_{suffix.upper()}", val)


def _client() -> TestClient:
    app = FastAPI()
    install_error_handlers(app)
    app.include_router(providers_module.router)
    # Stand in for an authenticated user; auth itself is covered separately.
    app.dependency_overrides[get_caller] = lambda: SimpleNamespace(id=uuid4())
    app.dependency_overrides[get_settings] = lambda: _SETTINGS
    return TestClient(app)


def test_startup_status_warns_on_a_partial_configuration(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _configure(monkeypatch, "amazon", client_id="id", client_secret="secret")
    _configure(monkeypatch, "criteo", client_id="id-only")
    _configure(monkeypatch, "tiktok", redirect_uri="https://r")

    with caplog.at_level("DEBUG", logger=providers_module.logger.name):
        providers_module.log_provider_status()

    warnings = [r.message for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 2
    assert "criteo" in warnings[0] and "INTERLOPER_CRITEO_CLIENT_SECRET" in warnings[0]
    assert "tiktok" in warnings[1] and "INTERLOPER_TIKTOK_CLIENT_ID, INTERLOPER_TIKTOK_CLIENT_SECRET" in warnings[1]
    assert any("amazon" in r.message for r in caplog.records if r.levelname == "DEBUG")


def test_list_providers_returns_configured_only_with_registry_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    _configure(monkeypatch, "amazon", client_id="amzn-id", client_secret="amzn-secret")
    _configure(monkeypatch, "criteo", client_id="id-only", redirect_uri="https://r")

    resp = _client().get("/oauth/providers")

    assert resp.status_code == 200
    body = resp.json()
    assert [p["key"] for p in body] == ["amazon"]
    amazon = body[0]
    assert amazon["client_id"] == "amzn-id"
    assert amazon["redirect_uri"] == "https://app.example.com/auth/amazon"
    assert amazon["auth_url"] == "https://www.amazon.com/ap/oa"
    assert amazon["label"] == "Amazon"
    # secrets must never be exposed by the public metadata endpoint
    assert "client_secret" not in amazon


def test_list_providers_derives_each_redirect_uri_unless_overridden(monkeypatch: pytest.MonkeyPatch) -> None:
    _configure(monkeypatch, "microsoft", client_id="id", client_secret="secret")
    _configure(monkeypatch, "tiktok", client_id="id", client_secret="secret", redirect_uri="https://other/cb")

    body = _client().get("/oauth/providers").json()

    assert {p["key"]: p["redirect_uri"] for p in body} == {
        "microsoft": "https://app.example.com/auth/microsoft",
        "tiktok": "https://other/cb",
    }


def test_exchange_unknown_provider_is_rejected() -> None:
    resp = _client().post("/oauth/providers/nope", json={"code": "x"})
    assert resp.status_code == 400


def test_exchange_unconfigured_provider_is_rejected() -> None:
    resp = _client().post("/oauth/providers/amazon", json={"code": "x"})
    assert resp.status_code == 400


def test_exchange_requires_authentication(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fully configured provider, but no session: the token exchange must not
    # be reachable anonymously (it spends the in-house OAuth credentials).
    _configure(monkeypatch, "amazon", client_id="id", client_secret="secret")
    app = FastAPI()
    install_error_handlers(app)
    app.include_router(providers_module.router)
    app.dependency_overrides[get_store] = lambda: SimpleNamespace()
    app.dependency_overrides[get_login] = lambda: _LOGIN
    resp = TestClient(app).post("/oauth/providers/amazon", json={"code": "x"})
    assert resp.status_code == 401


# -- Exchange route ------------------------------------------------------------


def _mock_async_client(monkeypatch: pytest.MonkeyPatch, handler) -> None:
    """Route the exchange's AsyncClient through a mock transport."""
    real = httpx2.AsyncClient

    def factory(**kwargs):
        return real(transport=httpx2.MockTransport(handler), **kwargs)

    monkeypatch.setattr(httpx2, "AsyncClient", factory)


def test_exchange_spends_env_credentials_and_relays_the_raw_response(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        captured.append(request)
        return httpx2.Response(200, json={"refresh_token": "rt"})

    _mock_async_client(monkeypatch, handler)
    _configure(monkeypatch, "amazon", client_id="cid", client_secret="cs")

    resp = _client().post("/oauth/providers/amazon", json={"code": "the-code"})

    assert resp.status_code == 200
    # The app secret is spent server-side, never returned: only the
    # provider's token response reaches the browser.
    assert resp.json() == {"refresh_token": "rt"}
    (request,) = captured
    assert str(request.url) == PROVIDERS["amazon"].token_url
    assert json.loads(request.content) == {
        "grant_type": "authorization_code",
        "code": "the-code",
        "redirect_uri": "https://app.example.com/auth/amazon",
        "client_id": "cid",
        "client_secret": "cs",
    }


def test_exchange_follows_trailing_slash_redirect(monkeypatch: pytest.MonkeyPatch) -> None:
    # Providers such as TikTok 3xx-redirect to the trailing-slash URL; the
    # route's client must follow it rather than surfacing the redirect page
    # as an error.
    def handler(request: httpx2.Request) -> httpx2.Response:
        if not request.url.path.endswith("/token/"):
            return httpx2.Response(307, headers={"Location": f"{request.url}/"})
        return httpx2.Response(200, json={"refresh_token": "rt"})

    _mock_async_client(monkeypatch, handler)
    _configure(monkeypatch, "amazon", client_id="cid", client_secret="cs")

    resp = _client().post("/oauth/providers/amazon", json={"code": "the-code"})

    assert resp.status_code == 200
    assert resp.json() == {"refresh_token": "rt"}


def test_exchange_relays_a_provider_rejection_as_a_500(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 4xx from the provider becomes a 500 carrying its body, not a traceback."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(400, text="invalid_grant")

    _mock_async_client(monkeypatch, handler)
    _configure(monkeypatch, "amazon", client_id="cid", client_secret="cs")

    resp = _client().post("/oauth/providers/amazon", json={"code": "stale"})

    assert resp.status_code == 500
    assert resp.json()["detail"] == "Failed to exchange auth code: invalid_grant"


def test_exchange_relays_a_transport_failure_as_a_500(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unreachable provider is a 500, and the code never leaks into the detail."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        raise httpx2.ConnectError("no route to host")

    _mock_async_client(monkeypatch, handler)
    _configure(monkeypatch, "amazon", client_id="cid", client_secret="cs")

    resp = _client().post("/oauth/providers/amazon", json={"code": "the-code"})

    assert resp.status_code == 500
    assert "no route to host" in resp.json()["detail"]
    assert "the-code" not in resp.json()["detail"]


def test_exchange_relays_the_providers_parsed_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """The route hands the body to the provider's parser: TikTok's envelope is unwrapped."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"code": 0, "message": "OK", "data": {"access_token": "at"}})

    _mock_async_client(monkeypatch, handler)
    _configure(monkeypatch, "tiktok", client_id="cid", client_secret="cs")

    resp = _client().post("/oauth/providers/tiktok", json={"code": "the-code"})

    assert resp.status_code == 200
    assert resp.json() == {"access_token": "at"}


def test_exchange_relays_an_in_band_provider_rejection_as_a_500(monkeypatch: pytest.MonkeyPatch) -> None:
    """A rejection TikTok reports inside a 200 body is a failure, not a token-less success."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"code": 40002, "message": "auth_code invalid", "request_id": "req"})

    _mock_async_client(monkeypatch, handler)
    _configure(monkeypatch, "tiktok", client_id="cid", client_secret="cs")

    resp = _client().post("/oauth/providers/tiktok", json={"code": "stale"})

    assert resp.status_code == 500
    assert "auth_code invalid" in resp.json()["detail"]
