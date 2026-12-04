"""The sign-in providers a deployment offers, the session a login keeps between its two legs, and the links it seals."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import Iterable
from datetime import timedelta
from typing import TYPE_CHECKING

from cryptography.fernet import Fernet, InvalidToken
from fastapi import FastAPI
from interloper_db.crypto import derive_fernet_key
from starlette.middleware.sessions import SessionMiddleware
from starlette.responses import Response

from interloper_api.auth.google import GoogleProvider
from interloper_api.auth.link import LINK_EXPIRY, LinkProposal
from interloper_api.auth.microsoft import MicrosoftProvider
from interloper_api.auth.provider import LoginProvider

if TYPE_CHECKING:
    from interloper_api.settings import ApiSettings

SESSION_COOKIE = "login_state"
SESSION_PATH = "/api/auth"
SESSION_MAX_AGE = 600
_SESSION_KEY_LABEL = b"interloper login state"
_LINK_KEY_LABEL = b"interloper link"

PROVIDERS: tuple[type[LoginProvider], ...] = (GoogleProvider, MicrosoftProvider)


class Login:
    """The sign-in providers a deployment offers, and the session their logins keep.

    A login keeps its ``state``, nonce, PKCE verifier and destination in a
    signed session cookie scoped to the login routes, alive for the ten
    minutes a login may take. Every API replica must be able to read a cookie
    another one wrote, so it is signed with a key derived from the instance's
    encryption secret, which login therefore requires. The links emailed to
    confirm a :class:`LinkProposal` carry it encrypted, under a key derived
    from the same secret for links alone.

    Attributes:
        providers: The providers offered, by name.
    """

    def __init__(
        self,
        providers: Iterable[LoginProvider],
        *,
        encryption_key: str,
        cookie_secure: bool,
        session_expiry: timedelta,
    ) -> None:
        """Offer the providers, and derive the keys of the session cookie and the links.

        Args:
            providers: The providers offered.
            encryption_key: The instance's encryption secret, from which both
                keys are derived.
            cookie_secure: Whether the login's cookies are sent over HTTPS only.
            session_expiry: How long the login session a login opens stays valid.
        """
        self.providers = {provider.name: provider for provider in providers}
        self._cookie_secure = cookie_secure
        self._session_expiry = session_expiry
        self._session_secret = hmac.new(encryption_key.encode(), _SESSION_KEY_LABEL, hashlib.sha256).hexdigest()
        link_secret = hmac.new(encryption_key.encode(), _LINK_KEY_LABEL, hashlib.sha256).hexdigest()
        self._links = Fernet(derive_fernet_key(link_secret))

    @classmethod
    def from_settings(cls, settings: ApiSettings) -> Login | None:
        """Offer every provider the settings configure a client for, while login is on.

        Login on needs the encryption key: without one this refuses with the
        :class:`~interloper.errors.ConfigError` naming it, so the API does
        not start.

        Args:
            settings: The API's settings.

        Returns:
            The login, offering no provider when none is configured; ``None``
            while login is off.
        """
        if not settings.auth.enabled:
            return None
        key = settings.encryption.require_key("auth.enabled")
        providers = [provider_type.from_settings(settings) for provider_type in PROVIDERS]
        configured = [provider for provider in providers if provider is not None]
        return cls(
            configured,
            encryption_key=key,
            cookie_secure=settings.auth.cookie_secure,
            session_expiry=settings.auth.session_expiry,
        )

    def set_session_cookie(self, response: Response, token: str) -> None:
        """Hand a browser its login session: the cookie every authenticated app request carries.

        Args:
            response: The response that signs the browser in.
            token: The session token, from ``store.tokens.create_session``.
        """
        response.set_cookie(
            key="session_token",
            value=token,
            httponly=True,
            samesite="lax",
            secure=self._cookie_secure,
            max_age=int(self._session_expiry.total_seconds()),
            path="/",
        )

    def seal_link(self, proposal: LinkProposal) -> str:
        """Encrypt a proposal into the token a link emailed to confirm it carries.

        Args:
            proposal: The proposal.

        Returns:
            The token, URL-safe and opaque: it holds the proposal, so nothing
            is stored, and reveals none of it, so the URL carries no address
            or account id.
        """
        return self._links.encrypt(json.dumps(proposal.as_mapping()).encode()).decode()

    def open_link(self, token: str, *, max_age: timedelta = LINK_EXPIRY) -> LinkProposal | None:
        """Read the proposal a link's token carries.

        Args:
            token: The token.
            max_age: How long after signing the token is honoured, an hour by
                default.

        Returns:
            The proposal, or ``None`` when the token was not sealed by this
            instance, was altered, or expired.
        """
        try:
            sealed = self._links.decrypt(token.encode(), ttl=int(max_age.total_seconds()))
        except InvalidToken:
            return None
        return LinkProposal.from_mapping(json.loads(sealed))

    def providers_of(self, issuers: Iterable[str]) -> list[LoginProvider]:
        """Name the offered providers that issue any of a person's identities.

        Args:
            issuers: The issuers of the identities.

        Returns:
            The providers, in the order offered; an issuer no offered
            provider issues names none.
        """
        issuers = set(issuers)
        return [provider for provider in self.providers.values() if any(provider.issues(issuer) for issuer in issuers)]

    def install(self, app: FastAPI) -> None:
        """Add the session a login keeps between its two routes.

        Only the authentication routes receive its cookie, and it lives as
        long as a login may take.

        Args:
            app: The application.
        """
        app.add_middleware(
            SessionMiddleware,
            secret_key=self._session_secret,
            session_cookie=SESSION_COOKIE,
            max_age=SESSION_MAX_AGE,
            path=SESSION_PATH,
            same_site="lax",
            https_only=self._cookie_secure,
        )
