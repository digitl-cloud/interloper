"""The database package's settings sections: the database, login, encryption and the quota defaults."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Annotated, Any, ClassVar
from urllib.parse import quote

from interloper.errors import ConfigError
from interloper.settings import Settings
from pydantic import Field, field_validator
from pydantic_settings import NoDecode

from interloper_db.crypto import make_cipher


class PostgresSettings(Settings):
    """PostgreSQL connection settings."""

    public: ClassVar[frozenset[str]] = frozenset({"host", "port", "database", "statement_timeout"})

    host: str = Field(default="localhost", description="Database host.")
    port: int = Field(default=5432, description="Database port.")
    user: str = Field(default="", description="Database user.")
    password: str = Field(default="", description="Database password.")
    database: str = Field(default="interloper", description="Database name.")
    statement_timeout: float | None = Field(
        default=None,
        gt=0,
        description="Seconds after which the server cancels a statement of the process engine, sent as the libpq "
        "`statement_timeout` option; unset leaves the server's own setting untouched.",
    )

    @property
    def dsn(self) -> str:
        """The SQLAlchemy URL of the database, user and password percent-encoded.

        The URL names the psycopg 3 driver: a bare ``postgresql://`` leaves the choice to SQLAlchemy, whose
        default changed between releases.

        Returns:
            ``postgresql+psycopg://user:password@host:port/database``.
        """
        credentials = f"{quote(self.user, safe='')}:{quote(self.password, safe='')}"
        return f"postgresql+psycopg://{credentials}@{self.host}:{self.port}/{self.database}"

    @property
    def location(self) -> str:
        """The database this connects to, safe to print: no credentials.

        Returns:
            ``host:port/database``.
        """
        return f"{self.host}:{self.port}/{self.database}"

    @property
    def configured(self) -> bool:
        """Whether a Postgres is configured: the config file's block or an environment variable sets a field.

        Returns:
            ``True`` when any field was set, ``False`` when every field is its default.
        """
        return bool(self.model_fields_set)


class AuthSettings(Settings):
    """Login: whether people sign in, the providers they sign in with, and the session they keep.

    On by default. Off, nobody signs in and every caller (the API, its
    realtime socket, the MCP server) acts as the local developer, a
    super-admin; the network is then the only boundary.

    The list fields take a comma-separated string from the environment
    (``INTERLOPER_AUTH_SUPER_ADMIN_EMAILS=a@x.com,b@x.com``) or a list from
    YAML.
    """

    public: ClassVar[frozenset[str]] = frozenset(
        {
            "enabled",
            "cookie_secure",
            "session_expiry_days",
            "access_token_expiry_minutes",
            "refresh_token_expiry_days",
            "super_admin_emails",
            "allowed_domains",
        }
    )

    enabled: bool = Field(
        default=True,
        description="Make people sign in, which needs `encryption.key`. Off, nobody signs in and every caller acts as "
        "the local developer, a super-admin, so the platform answers only the hosts `server` names and the "
        "loopback, and refuses a write or a realtime socket from another origin.",
    )
    google_client_id: str = Field(
        default="",
        description="Google OAuth web client id; its authorised redirect URI is "
        "`<server.external_url>/api/auth/google/callback`.",
    )
    google_client_secret: str = Field(default="", description="Google OAuth web client secret.")
    microsoft_client_id: str = Field(
        default="",
        description="Microsoft Entra application (client) id, multi-tenant, emitting the `email` and `xms_edov` "
        "optional ID token claims; its redirect URI is `<server.external_url>/api/auth/microsoft/callback`.",
    )
    microsoft_client_secret: str = Field(default="", description="Microsoft Entra client secret.")
    cookie_secure: bool = Field(default=True, description="Send the session cookie over HTTPS only.")
    session_expiry_days: int = Field(default=30, description="Days a session stays valid.")
    access_token_expiry_minutes: int = Field(default=60, description="Minutes an OAuth access token stays valid.")
    refresh_token_expiry_days: int = Field(
        default=30, description="Days an OAuth refresh token stays valid, counted again from each rotation."
    )
    super_admin_emails: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="Emails promoted to platform-wide super-admin when the API starts and on login; "
        "promotion only, removing an email never demotes.",
    )
    allowed_domains: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="Email domains allowed to sign up; empty keeps signup open. Configured super-admins, pending "
        "invitations and existing profiles always pass.",
    )

    @field_validator("super_admin_emails", "allowed_domains", mode="before")
    @classmethod
    def _parse_comma_list(cls, value: Any) -> list[str]:
        """Accept a comma-separated string (env) or a list (YAML).

        Args:
            value: The raw value: a comma-separated string from env, or an
                iterable of entries from YAML.

        Returns:
            Trimmed, lowercased entries with empties dropped and any leading
            ``@`` stripped (so ``@example.com`` and ``example.com`` both work).
        """
        if isinstance(value, str):
            value = value.split(",")
        return [entry.strip().lower().lstrip("@") for entry in value if entry and entry.strip()]

    @property
    def session_expiry(self) -> timedelta:
        """How long a login session stays valid.

        Returns:
            ``session_expiry_days`` as a duration.
        """
        return timedelta(days=self.session_expiry_days)

    @property
    def access_token_expiry(self) -> timedelta:
        """How long an OAuth access token stays valid.

        Returns:
            ``access_token_expiry_minutes`` as a duration.
        """
        return timedelta(minutes=self.access_token_expiry_minutes)

    @property
    def refresh_token_expiry(self) -> timedelta:
        """How long an OAuth refresh token stays valid, counted again from each rotation.

        Returns:
            ``refresh_token_expiry_days`` as a duration.
        """
        return timedelta(days=self.refresh_token_expiry_days)


class EncryptionSettings(Settings):
    """Whether sensitive resources are encrypted at rest, and the key the platform encrypts and signs with.

    Encryption is on by default, and with it the key is required: a process
    holding the store (the API, the scheduler, the MCP server) refuses to
    start without one, rather than failing on the first write. Login needs
    the key too, to sign what it keeps between requests. A run's process
    never reads it: what it loads arrives decrypted, and its token is a
    stored one.
    """

    public: ClassVar[frozenset[str]] = frozenset({"enabled"})

    enabled: bool = Field(
        default=True,
        description="Encrypt the payloads of sensitive resources (connections) at rest, which needs `key`; off "
        "stores them in plaintext.",
    )
    key: str = Field(
        default="",
        description="Secret the platform encrypts sensitive resources with, and signs the login's state, emailed "
        "links and OAuth authorization requests with; required while encryption or login (`auth.enabled`) is on.",
    )

    def require_key(self, switch: str) -> str:
        """The key, which a setting that is on needs.

        Args:
            switch: The setting that needs it, ``encryption.enabled`` or
                ``auth.enabled``.

        Returns:
            The key.

        Raises:
            ConfigError: When no key is set, naming the setting that needs it.
        """
        if not self.key:
            raise ConfigError(
                f"{switch} is on, which needs encryption.key: set INTERLOPER_ENCRYPTION_KEY, or turn {switch} off"
            )
        return self.key

    def cipher(self) -> tuple[Callable[[bytes], bytes], Callable[[bytes], bytes]] | None:
        """The pair sensitive resources are encrypted and decrypted with.

        Encryption on needs the key: without one, :meth:`require_key` refuses.

        Returns:
            ``(encrypt, decrypt)``, or ``None`` when encryption is off.
        """
        if not self.enabled:
            return None
        return make_cipher(self.require_key("encryption.enabled"))


class QuotaSettings(Settings):
    """Default per-organisation quota limits; unset means unlimited.

    Per-organisation overrides live in the ``quotas`` table and win over
    these defaults.
    """

    public: ClassVar[frozenset[str]] = frozenset(
        {"max_sources", "max_assets_per_source", "max_successful_runs_per_month", "max_backfill_partitions"}
    )

    max_sources: int | None = Field(default=None, description="Sources an organisation may hold.")
    max_assets_per_source: int | None = Field(default=None, description="Assets a source may enable.")
    max_successful_runs_per_month: int | None = Field(
        default=None, description="Successful runs an organisation may complete per UTC month."
    )
    max_backfill_partitions: int | None = Field(default=None, description="Partitions one backfill may span.")
