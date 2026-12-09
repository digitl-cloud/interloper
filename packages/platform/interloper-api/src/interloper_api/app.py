"""FastAPI application factory for the interloper API."""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import APIRouter, Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from interloper.catalog import Catalog
from interloper.errors import ConfigError
from interloper_db import (
    ComponentExistsError,
    ComponentLoadError,
    ConflictError,
    DecryptionError,
    InUseError,
    NotFoundError,
    QuotaExceededError,
    Store,
)
from interloper_db.store import ComponentRef
from pydantic import TypeAdapter
from starlette.concurrency import run_in_threadpool

from interloper_api.auth import Login, NetworkBoundary
from interloper_api.dependencies import State, require_viewer, share_read_session
from interloper_api.oauth import AuthorizationServer, CrossOriginMiddleware
from interloper_api.requests import RequestLog
from interloper_api.routes import (
    admin,
    apps,
    assets,
    auth,
    backfills,
    collection,
    components,
    executions,
    extensions,
    health,
    oauth,
    organisations,
    overview,
    providers,
    relations,
    runs,
    tokens,
    websocket,
)
from interloper_api.routes import catalog as catalog_routes
from interloper_api.settings import ApiSettings

logger = logging.getLogger(__name__)

#: Routers mounted under ``/api`` for every deployment: the caller's own, the
#: organisation management and super-admin ones, the installed extensions, a
#: run's ingest, and the probes.
_ROUTERS: tuple[APIRouter, ...] = (
    auth.router,
    oauth.router,
    organisations.router,
    admin.router,
    providers.router,
    tokens.router,
    apps.router,
    extensions.router,
    runs.router,
    health.router,
)

#: Routers acting in one organisation, mounted under ``/api/organisations/{org_id}``.
#: The agent's and the extensions' are absent by design: they are optional and
#: mounted by :func:`_mount_agent` and :func:`_mount_extensions`.
_ORG_ROUTERS: tuple[APIRouter, ...] = (
    organisations.org_router,
    catalog_routes.org_router,
    collection.org_router,
    components.org_router,
    assets.org_router,
    relations.org_router,
    runs.org_router,
    executions.org_router,
    backfills.org_router,
    overview.org_router,
    websocket.org_router,
)

ORG_PREFIX = "/organisations/{org_id}"


# -- Error handling ------------------------------------------------------------


#: Framework errors that have an HTTP meaning, by the status each answers.
#: A stored component this deployment can no longer build is a 409: the record
#: stays broken until a user repoints, re-keys or rewrites it, so the reason is
#: surfaced instead of an opaque 500. Anything absent here is a bug and stays a 500.
_ERROR_STATUS: dict[type[Exception], int] = {
    ConfigError: 400,
    NotFoundError: 404,
    ConflictError: 409,
    ComponentLoadError: 409,
    DecryptionError: 409,
}


async def _plain_error(_request: Request, exception: Exception) -> JSONResponse:
    """Render a framework error as its mapped status, the message as ``detail``.

    Args:
        _request: The incoming request, unused.
        exception: The raised error, an instance of exactly one key of
            :data:`_ERROR_STATUS` (none of the keys subclasses another).

    Returns:
        The response, at the status mapped to the error's class.
    """
    status = next(status for error_type, status in _ERROR_STATUS.items() if isinstance(exception, error_type))
    return JSONResponse(status_code=status, content={"detail": str(exception)})


# A ref never goes through jsonable_encoder, whose dataclasses.asdict deep-copies its collection.
_REFERRERS = TypeAdapter(list[ComponentRef])


async def _in_use(_request: Request, exception: InUseError) -> JSONResponse:
    """Render a refused deletion as a 409 naming what still depends on the record.

    Args:
        _request: The incoming request, unused.
        exception: The raised :class:`InUseError`.

    Returns:
        A 409 response whose ``detail`` carries the message and the referrers
        as ``used_by``.
    """
    used_by = _REFERRERS.dump_python(exception.referrers, mode="json")
    return JSONResponse(status_code=409, content={"detail": {"message": str(exception), "used_by": used_by}})


async def _component_exists(_request: Request, exception: ComponentExistsError) -> JSONResponse:
    """Render a create under a taken id as a 409 naming the id.

    Args:
        _request: The incoming request, unused.
        exception: The raised :class:`ComponentExistsError`.

    Returns:
        A 409 response whose ``detail`` carries the message and the taken id
        as ``component_id``.
    """
    return JSONResponse(
        status_code=409,
        content={"detail": {"message": str(exception), "component_id": str(exception.component_id)}},
    )


async def _quota_exceeded(_request: Request, exception: QuotaExceededError) -> JSONResponse:
    """Render store-level quota enforcement as a 429 with structured context.

    Args:
        _request: The incoming request, unused.
        exception: The raised :class:`QuotaExceededError`.

    Returns:
        A 429 response whose ``detail`` carries the message plus the quota
        name, its limit, and the amount already used.
    """
    return JSONResponse(
        status_code=429,
        content={
            "detail": {
                "message": str(exception),
                "quota": exception.quota,
                "limit": exception.limit,
                "used": exception.used,
            }
        },
    )


#: Errors whose response carries more than the message.
_STRUCTURED_ERRORS: dict[type[Exception], Any] = {
    ComponentExistsError: _component_exists,
    InUseError: _in_use,
    QuotaExceededError: _quota_exceeded,
}


def install_error_handlers(app: FastAPI) -> None:
    """Answer every framework error that has an HTTP meaning with its status.

    Routes raise the store's errors as they come; this one mapping turns them
    into responses, so no handler translates an exception by hand.

    Args:
        app: The application to install the handlers on.
    """
    for error_type in _ERROR_STATUS:
        app.add_exception_handler(error_type, _plain_error)
    for error_type, handler in _STRUCTURED_ERRORS.items():
        app.add_exception_handler(error_type, handler)


# -- Application factory -------------------------------------------------------


def create_app(
    store: Store,
    catalog: Catalog,
    settings: ApiSettings,
    cors_origins: list[str] | None = None,
    **kwargs: Any,
) -> FastAPI:
    """Create the FastAPI application with all routes.

    The routes the installed packages declare mount under
    ``/api/organisations/{org_id}/ext/<name>``, their UI bundles under
    ``/api/ext/<name>/ui/<digest>``. With login off, every caller acts as the
    local developer and :class:`NetworkBoundary` guards the application. A
    read request's store calls share one
    database session (:mod:`~interloper_api.dependencies.database`). On
    startup the application promotes the configured super-admins and starts
    the realtime listener.

    Args:
        store: The ``Store`` instance for persistence.
        catalog: Catalog instance.
        settings: Every section the API reads; the factory also builds the
            secrets-redacted snapshot of every declared section for the
            super-admin ``/admin/config`` view. The agent routes
            mount only when they enable the agent and the ``agent`` extra
            is installed.
        cors_origins: Allowed CORS origins. Only needed in dev mode for direct
            WebSocket connections that bypass the Vite proxy.
        **kwargs: Additional kwargs forwarded to ``FastAPI()``.

    Returns:
        The configured FastAPI application.
    """
    # Function-scoped, so the shared session closes once the handler returns, before the response is sent.
    read_session = Depends(share_read_session, scope="function")
    app = FastAPI(title="Interloper API", lifespan=_lifespan, dependencies=[read_session], **kwargs)

    install_error_handlers(app)

    # A listing is hundreds of kilobytes of repetitive JSON, a tenth of that compressed. Level 4 stays
    # within an eighth of level 9's size for half its time, and zlib releases the GIL while it works.
    app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=4)
    if cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=cors_origins,
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )
    # Added last, so it answers a client-facing endpoint's preflight before the policy above can refuse it.
    app.add_middleware(CrossOriginMiddleware)
    app.add_middleware(RequestLog)
    login = Login.from_settings(settings)
    if login is None:
        app.add_middleware(NetworkBoundary, server=settings.server)
    else:
        login.install(app)

    api = APIRouter(prefix="/api")
    for router in _ROUTERS:
        api.include_router(router)
    for org_router in _ORG_ROUTERS:
        api.include_router(org_router, prefix=ORG_PREFIX)
    agent_model = _mount_agent(api, settings)
    _mount_extensions(app, api)
    app.include_router(api)
    app.include_router(oauth.well_known_router)

    app.state.interloper = _state(store, catalog, settings, agent_model=agent_model, login=login)

    providers.log_provider_status()

    return app


# -- Internals -----------------------------------------------------------------


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Promote the configured super-admins, then serve with the realtime listener running.

    ``auth.super_admin_emails`` is applied here as well as at login, so a
    deployment shipping a new list promotes the profiles that already exist
    without waiting for them to sign in again.

    Args:
        app: The application being started; its state carries the store and
            the settings.

    Yields:
        None, while the application serves.
    """
    state: State = app.state.interloper
    emails = state.settings.auth.super_admin_emails
    promoted = await run_in_threadpool(state.store.profiles.promote_super_admins, emails)
    for profile in promoted:
        logger.info("Promoted profile %s to super-admin.", profile.id)
    async with websocket.realtime_lifespan(app):
        yield


def _mount_agent(api: APIRouter, settings: ApiSettings) -> str | None:
    """Mount the optional agent routes when the settings enable the agent.

    The conversation routes go under the organisation prefix, the tool list outside it.

    Args:
        api: The ``/api`` router to mount onto.
        settings: The API's settings; ``agent`` is ``None`` without the agent package.

    Returns:
        The model the mounted agent runs on, or ``None`` when the routes are not mounted.
    """
    if settings.agent is None or not settings.agent.enabled:
        logger.debug("Agent routes not mounted: the agent is not enabled (agent.enabled).")
        return None

    try:
        from interloper_api.routes import agent as agent_routes
    except ImportError:
        logger.warning(
            "Agent routes not mounted: the 'agent' extra is not installed "
            "(install interloper-api[agent]); /agent endpoints will return 404."
        )
        return None

    api.include_router(agent_routes.router)
    api.include_router(agent_routes.org_router, prefix=ORG_PREFIX)
    return settings.agent.model


def _mount_extensions(app: FastAPI, api: APIRouter) -> None:
    """Mount what the installed packages declare: their routers, the viewer role their floor, and their UI bundles.

    A router or bundle that fails to load is skipped and recorded, so the
    listing and the configuration page name it while every other one serves.

    Args:
        app: The application the bundles' files are served from, outside
            every authenticated route.
        api: The ``/api`` router the routers are mounted onto.
    """
    for name, router in extensions.EXTENSION_ROUTERS.items():
        api.include_router(router, prefix=f"{ORG_PREFIX}/ext/{name}", dependencies=[Depends(require_viewer)])
        logger.debug("Extension routes '%s' mounted at /api%s/ext/%s.", name, ORG_PREFIX, name)
    for name, bundle in extensions.UI_BUNDLES.items():
        if not isinstance(bundle, extensions.UIBundle):
            continue
        path = extensions.UI_PATH.format(name=name, digest=bundle.digest)
        app.mount(path, extensions.BundleFiles(bundle), name=f"ext-ui-{name}")
        logger.debug("Extension UI '%s' served at %s.", name, path)


def _state(
    store: Store,
    catalog: Catalog,
    settings: ApiSettings,
    *,
    agent_model: str | None,
    login: Login | None,
) -> State:
    """Build the state the request dependencies read back.

    Args:
        store: The ``Store`` instance.
        catalog: Catalog instance.
        settings: The API's settings.
        agent_model: The model the mounted agent runs on, or ``None`` when
            the agent routes are not mounted; recorded as a feature flag and
            in the admin config snapshot.
        login: The sign-in providers offered, already installed on the
            app, or ``None`` while login is off; recorded as a feature flag.

    Returns:
        The state.
    """
    features = {"agent": agent_model is not None, "login": login is not None}
    agent = None
    if agent_model is not None:
        from interloper_agent.agent import build_agent

        agent = build_agent(agent_model)
    return State(
        store=store,
        catalog=catalog,
        settings=settings,
        admin_config=admin.AdminConfigResponse.from_declared(features=features, catalog=catalog),
        agent=agent,
        features=features,
        authorization_server=_authorization_server(store, settings, login),
        login=login,
    )


def _authorization_server(store: Store, settings: ApiSettings, login: Login | None) -> AuthorizationServer | None:
    """Build the OAuth authorization server, when the deployment can run one.

    Args:
        store: The ``Store`` instance.
        settings: The API's settings.
        login: The login, ``None`` while login is off: nobody can then grant
            an app access.

    Returns:
        The server, or ``None`` while login is off, or when the issuer is
        refused (plain http on a non-loopback host).
    """
    if login is None:
        return None
    try:
        return AuthorizationServer.from_settings(store, settings)
    except ValueError as error:
        logger.warning("OAuth authorization server not mounted: %s (server.external_url).", error)
        return None
