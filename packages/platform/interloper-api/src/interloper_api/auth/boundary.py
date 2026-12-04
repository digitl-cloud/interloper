"""What stands between the network and the platform while login is off.

With login off, whoever reaches the platform acts as the local developer, so
the network is the only boundary, narrowed to what the ``server`` settings
name: the hosts the platform is reached at, and its own origin.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from starlette.datastructures import Headers
from starlette.responses import PlainTextResponse
from starlette.websockets import WebSocketClose

if TYPE_CHECKING:
    from interloper.settings import ServerSettings
    from starlette.types import ASGIApp, Receive, Scope, Send

logger = logging.getLogger(__name__)

_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


class NetworkBoundary:
    """ASGI middleware answering only the platform's own hosts, and refusing what another site starts.

    A request addressed to a host the ``server`` settings do not name, nor
    the loopback, is refused, so a site whose name resolves to the platform's
    address (DNS rebinding) reads nothing. A write, or a realtime socket,
    whose ``Origin`` is neither the app's own nor the host it addressed is
    refused, so a page on another site acts on nothing and listens to
    nothing. A request without an ``Origin`` comes from no web page, a run's
    pod or a script, and passes.

    Attributes:
        app: The application it wraps.
    """

    def __init__(self, app: ASGIApp, *, server: ServerSettings) -> None:
        """Wrap the application.

        Args:
            app: The application it guards.
            server: The settings naming the hosts the platform is reached at
                and its own origin.
        """
        self.app = app
        self._hosts = server.hosts
        self._origin = server.origin

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Serve the request when it may reach the platform, refuse it otherwise.

        Args:
            scope: The connection's scope.
            receive: The channel the request arrives on.
            send: The channel the response leaves on.
        """
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        refusal = self._refusal(scope)
        if refusal is None:
            await self.app(scope, receive, send)
            return
        logger.warning("Refused %s %s: %s (login is off)", scope.get("method", "WEBSOCKET"), scope["path"], refusal)
        if scope["type"] == "websocket":
            await WebSocketClose()(scope, receive, send)
            return
        await PlainTextResponse(refusal, status_code=403)(scope, receive, send)

    def _refusal(self, scope: Scope) -> str | None:
        """Say why the request may not reach the platform, if it may not.

        Args:
            scope: The connection's scope.

        Returns:
            The reason, or ``None`` when the request may pass.
        """
        headers = Headers(scope=scope)
        host = headers.get("host", "")
        if urlsplit(f"//{host}").hostname not in self._hosts:
            return f"host {host!r} is not one the server settings name"
        origin = headers.get("origin")
        if origin is None or (scope["type"] == "http" and scope["method"] in _SAFE_METHODS):
            return None
        if origin == self._origin or urlsplit(origin).netloc == host:
            return None
        return f"origin {origin!r} is another site's"
