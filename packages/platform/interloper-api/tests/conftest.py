"""Shared fixtures for the API tests."""

from __future__ import annotations

import json
import socket
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx2
import interloper as il
import pytest
import sqlalchemy
from interloper.extension import Manifests
from interloper.registry import Registry
from interloper.registry import base as registry_base
from interloper.settings import RunnerSettings, ServerSettings, TelemetrySettings
from interloper_agent.settings import AgentSettings
from interloper_db import Store
from interloper_db import engine as engine_module
from interloper_db.models import (
    AuthorizationCode,
    Conversation,
    Identity,
    OAuthClient,
    Organisation,
    Profile,
    Token,
    UserOrganisation,
    table_of,
)
from interloper_db.settings import EncryptionSettings, PostgresSettings, QuotaSettings
from interloper_db.store import ComponentRef
from interloper_db.store.collection import ComponentStatus
from sqlalchemy import event
from sqlalchemy.pool import StaticPool

from interloper_api.dependencies import State
from interloper_api.oauth import ClientMetadataFetcher
from interloper_api.routes import admin as admin_module
from interloper_api.routes import extensions as extensions_module
from interloper_api.routes.admin import AdminConfigResponse
from interloper_api.settings import ApiSettings, AuthSettings, SmtpSettings
from interloper_api.ui import DevServerUI, UIBundle

PUBLIC_ADDRESS = "160.79.104.10"

VITE_MANIFEST: dict[str, dict[str, Any]] = {
    "src/index.ts": {
        "file": "assets/index-3f9a1c.js",
        "isEntry": True,
        "imports": ["_shared-77aa01.js"],
        "css": ["assets/index-b72e04.css"],
    },
    "_shared-77aa01.js": {
        "file": "assets/shared-77aa01.js",
        "imports": ["src/index.ts"],
        "css": ["assets/shared-0c11d2.css", "assets/index-b72e04.css"],
        "assets": ["assets/logo-5e5e5e.svg"],
    },
}


class FakeDocumentHost:
    """The network client metadata documents are read over, faked: name resolution and the documents served.

    Attributes:
        addresses: What each host name resolves to; ``claude.ai`` to a public address.
        documents: The JSON served under 200 at each client id URL; any other URL is a 404.
        requests: Every request the fetcher sent.
        respond: Answers a request; :meth:`serve` unless a test replaces it.
    """

    def __init__(self) -> None:
        """Start with ``claude.ai`` resolvable and nothing served."""
        self.addresses: dict[str, list[str]] = {"claude.ai": [PUBLIC_ADDRESS]}
        self.documents: dict[str, Any] = {}
        self.requests: list[httpx2.Request] = []
        self.respond: Callable[[httpx2.Request], httpx2.Response] = self.serve

    def getaddrinfo(self, host: str, port: int, *args: Any, **kwargs: Any) -> list[Any]:
        """Resolve a host name from :attr:`addresses`, as ``socket.getaddrinfo`` does.

        Args:
            host: The host name.
            port: The port.
            *args: The lookup's other arguments, ignored.
            **kwargs: Its keyword arguments, ignored.

        Returns:
            One stream entry per address.

        Raises:
            socket.gaierror: When the name is unknown.
        """
        if host not in self.addresses:
            raise socket.gaierror("unknown host")
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port)) for address in self.addresses[host]]

    def serve(self, request: httpx2.Request) -> httpx2.Response:
        """Serve the document at the URL the request names through its ``Host`` header.

        Args:
            request: The request, sent to an address.

        Returns:
            200 with the document, or 404.
        """
        url = f"https://{request.headers['host']}{request.url.raw_path.decode()}"
        if url not in self.documents:
            return httpx2.Response(404)
        return httpx2.Response(200, json=self.documents[url])

    def fetcher(self) -> ClientMetadataFetcher:
        """Build a fetcher whose requests reach this host.

        Returns:
            The fetcher.
        """

        def handle(request: httpx2.Request) -> httpx2.Response:
            self.requests.append(request)
            return self.respond(request)

        return ClientMetadataFetcher(transport=httpx2.MockTransport(handle))


@pytest.fixture
def document_host(monkeypatch: pytest.MonkeyPatch) -> FakeDocumentHost:
    """The faked network client metadata documents are read over; name resolution goes through it.

    Returns:
        The host.
    """
    host = FakeDocumentHost()
    monkeypatch.setattr(socket, "getaddrinfo", host.getaddrinfo)
    return host


@pytest.fixture
def fake_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ApiSettings:
    """The API's settings, with secrets planted so redaction can be proven.

    Every section they hold is activated, along with the runner, telemetry
    and database sections, so the config snapshot, which reads each declared
    section, sees the same values. The test runs where no config file can be
    found, so every other section takes its defaults.

    Args:
        tmp_path: The working directory of the test.
        monkeypatch: Moves the test into it.

    Returns:
        The API's settings.
    """
    monkeypatch.chdir(tmp_path)
    sections = [
        RunnerSettings(type="async", config={"max_workers": 8, "env": "r-secret"}),
        TelemetrySettings(
            enabled=True,
            protocol="grpc",
            endpoint="http://collector:4317",
            headers="secret-header=abc",
            traces=True,
            metrics=True,
            sample_ratio=1.0,
        ),
        ServerSettings(external_url="", port=3000),
        AuthSettings(
            allowed_domains=["digitlcloud.com"],
            super_admin_emails=["boss@example.com"],
            google_client_id="cid",
            google_client_secret="oauth-secret",
            session_expiry_days=30,
            access_token_expiry_minutes=60,
            cookie_secure=True,
        ),
        SmtpSettings(host="smtp.example.com", user="mailer", from_addr="noreply@x", password="smtp-secret"),
        EncryptionSettings(key="key-material"),
        PostgresSettings(password="pg-secret"),
        QuotaSettings(max_sources=None, max_assets_per_source=None, max_successful_runs_per_month=25),
        AgentSettings(enabled=True, model="google:gemini-2.5-flash"),
    ]
    for section in sections:
        type(section).activate(section)
    return ApiSettings.get()


@pytest.fixture
def app_state(fake_settings: ApiSettings) -> State:
    """The state ``create_app`` installs, over a store whose database is never connected to.

    Optional slots are empty; ``dataclasses.replace`` fills one.

    Args:
        fake_settings: The settings the state carries.

    Returns:
        The state.
    """
    catalog = il.Catalog(components={})
    return State(
        store=Store(catalog, engine=sqlalchemy.create_engine("sqlite://")),
        catalog=catalog,
        settings=fake_settings,
        admin_config=AdminConfigResponse.from_declared(features={}, catalog=catalog),
    )


@pytest.fixture
def load_extensions(install: Callable[..., None], monkeypatch: pytest.MonkeyPatch) -> Callable[..., Manifests]:
    """Show the API the packages ``install`` writes as the only installed ones, their routes and UIs loaded.

    Only the API's own reads are pointed at them, the listing, the config
    snapshot and the routes and UI registries; every other registry keeps the
    installation's manifests, so one first loaded during the test is not left
    holding throwaway entries.

    Args:
        install: Writes the throwaway packages, before the manifests are loaded.
        monkeypatch: Points the API's reads at them for the test.

    Returns:
        A function reading the installed packages' manifests and loading their
        routes and UIs, which returns the manifests; the UIs it is given by
        name override the declared ones, as ``interloper dev`` does.
    """

    def load(ui_overrides: dict[str, DevServerUI] | None = None) -> Manifests:
        manifests = Manifests()
        routers = Registry("routes", adopt=extensions_module._adopt_router)
        bundles: Registry[UIBundle | DevServerUI] = Registry("ui", adopt=extensions_module._adopt_bundle)
        for name, ui in (ui_overrides or {}).items():
            bundles.override(name, ui)
        with monkeypatch.context() as scoped:
            scoped.setattr(registry_base, "MANIFESTS", manifests)
            routers.keys()
            bundles.keys()
        monkeypatch.setattr(extensions_module, "MANIFESTS", manifests)
        monkeypatch.setattr(admin_module, "MANIFESTS", manifests)
        monkeypatch.setattr(extensions_module, "EXTENSION_ROUTERS", routers)
        monkeypatch.setattr(extensions_module, "UI_BUNDLES", bundles)
        return manifests

    return load


@pytest.fixture
def vite_build() -> Callable[..., Path]:
    """Write Vite builds: the manifest, the files it names, and an unhashed public file.

    Returns:
        A function writing a build into the directory it is given, created,
        from the chunks it is given or, by default, an entry importing a
        shared chunk that imports it back, the two sharing a stylesheet; it
        returns the directory.
    """

    def build(directory: Path, manifest: dict[str, dict[str, Any]] | None = None) -> Path:
        chunks = VITE_MANIFEST if manifest is None else manifest
        (directory / ".vite").mkdir(parents=True)
        (directory / ".vite" / "manifest.json").write_text(json.dumps(chunks))
        for chunk in chunks.values():
            for path in (chunk["file"], *chunk.get("css", ()), *chunk.get("assets", ())):
                (directory / path).parent.mkdir(parents=True, exist_ok=True)
                (directory / path).write_text(f"/* {path} */")
        (directory / "favicon.svg").write_text("<svg/>")
        return directory

    return build


@pytest.fixture
def make_ref() -> Callable[..., ComponentRef]:
    """A factory of component refs, for tests of what the API reports a component as.

    Returns:
        A function taking a kind, key and name, and the collection the ref
        belongs to (an empty one by default), that returns the ref under a
        fresh id.
    """

    def build(kind: str, key: str, name: str | None, collection: il.Collection | None = None) -> ComponentRef:
        return ComponentRef(
            id=str(uuid4()),
            kind=kind,
            key=key,
            source_key=None,
            parent_id=None,
            enabled=True,
            collection=collection or il.Collection(),
            status=ComponentStatus.OK,
            name=name,
            start=None,
        )

    return build


@pytest.fixture
def oauth_store() -> Iterator[Store]:
    """A store over a fresh in-memory database carrying the login and OAuth tables.

    Yields:
        The store, its engine disposed once the test finishes.
    """
    engine = engine_module.init_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)

    @event.listens_for(engine, "connect")
    def _configure_connection(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.execute("PRAGMA foreign_keys=ON")
        dbapi_connection.create_function("gen_random_uuid", 0, lambda: uuid4().hex)

    for model in (
        Profile,
        Identity,
        Organisation,
        UserOrganisation,
        Token,
        OAuthClient,
        AuthorizationCode,
        Conversation,
    ):
        table_of(model).create(engine)
    try:
        yield Store(catalog=il.Catalog(components={}))
    finally:
        engine.dispose()
        engine_module._engine = None
