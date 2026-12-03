"""Store: the framework's persistence layer and the facets it is made of."""

from __future__ import annotations

import logging
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import timedelta

from interloper.catalog import Catalog
from sqlalchemy import Engine
from sqlmodel import Session

from interloper_db.engine import engine_from_settings, get_engine
from interloper_db.session import shared_session, transaction
from interloper_db.settings import QuotaSettings
from interloper_db.store.backfills import BackfillStore
from interloper_db.store.components import ComponentStore, Hydrator
from interloper_db.store.conversations import ConversationStore
from interloper_db.store.dashboards import DashboardStore
from interloper_db.store.events import EventStore
from interloper_db.store.executions import ExecutionStore
from interloper_db.store.insights import InsightStore
from interloper_db.store.invitations import InvitationStore
from interloper_db.store.members import MemberStore
from interloper_db.store.oauth import OAuthStore
from interloper_db.store.organisations import OrganisationStore
from interloper_db.store.profiles import ProfileStore
from interloper_db.store.quotas import QuotaStore, UsageStore
from interloper_db.store.relations import RelationStore
from interloper_db.store.runs import RunStore
from interloper_db.store.tokens import TokenStore

logger = logging.getLogger(__name__)


class Store:
    """Framework-level persistence layer.

    Bridges catalog definitions and database rows to hydrate and persist
    interloper components. The store owns the engine, the catalog and the
    session policy; each entity is a facet reached through it —
    ``store.components``, ``store.runs``, ``store.members`` and so on.
    ``store.components.load`` hydrates a live component through the
    :class:`~interloper_db.store.components.Hydrator`.

    Attributes:
        profiles: Who a person is.
        organisations: The tenants.
        members: Who belongs to an organisation, with which role.
        invitations: Memberships not yet accepted.
        tokens: The secrets a user authenticates with: login sessions, personal and OAuth access tokens.
        oauth: The OAuth clients and the codes and refresh tokens they are granted.
        conversations: A member's conversations with the agent.
        dashboards: An organisation's dashboards and their widgets.
        components: Component CRUD, hydration and catalog status, for every kind.
        relations: The vocabulary-checked edges between components.
        runs: Runs, their attempts and their completion.
        backfills: Batches of runs over a partition range.
        events: What happened during a run.
        executions: Each operation's verdict in a run, derived from its events.
        insights: Health, outcomes, failures and coverage, one definition each.
        quotas: Limit resolution and the enforcement gates.
        usage: The usage ledger and the counts it is reconciled against.
    """

    def __init__(
        self,
        catalog: Catalog,
        engine: Engine | None = None,
        encrypt: Callable[[bytes], bytes] | None = None,
        decrypt: Callable[[bytes], bytes] | None = None,
        quota_defaults: QuotaSettings | None = None,
        session_expiry: timedelta = timedelta(days=30),
        access_token_expiry: timedelta = timedelta(minutes=60),
        refresh_token_expiry: timedelta = timedelta(days=30),
        served_from: str | None = None,
    ) -> None:
        """Initialize the store.

        Args:
            catalog: Catalog instance. Required for hydration.
            engine: Database engine the store operates on. Defaults to the
                already-initialized process engine.
            encrypt: Encrypts a serialised resource payload; ``None`` for no
                cipher, which makes resource persistence fail closed.
            decrypt: Decrypts a stored resource payload; ``None`` for no cipher.
            quota_defaults: The default limits enforced when an organisation
                has no override; ``None`` leaves everything unlimited.
            session_expiry: How long a login session stays valid, 30 days by default.
            access_token_expiry: How long an OAuth access token stays valid,
                60 minutes by default.
            refresh_token_expiry: How long an OAuth refresh token stays valid,
                30 days by default.
            served_from: The files the collection is served from, which makes
                it read-only to every writer but their apply; ``None`` for a
                collection the app edits.
        """
        self._catalog = catalog
        self._engine = engine or get_engine()
        self._encrypt = encrypt
        self._decrypt = decrypt
        self._quota_defaults = quota_defaults
        self._served_from = served_from

        # Each facet is handed what it works through, so its dependencies read
        # off its constructor and nothing reaches back into the store.
        self.profiles = ProfileStore(self._engine)
        self.organisations = OrganisationStore(self._engine)
        self.members = MemberStore(self._engine)
        self.invitations = InvitationStore(self._engine)
        self.tokens = TokenStore(self._engine, session_expiry=session_expiry, access_token_expiry=access_token_expiry)
        self.oauth = OAuthStore(self._engine, self.tokens, refresh_token_expiry=refresh_token_expiry)
        self.conversations = ConversationStore(self._engine)
        self.dashboards = DashboardStore(self._engine)
        self.relations = RelationStore(self._engine, catalog, served_from=served_from)
        self.quotas = QuotaStore(self._engine, lambda: self._quota_defaults)
        self.usage = UsageStore(self._engine)
        self.events = EventStore(self._engine)
        self.backfills = BackfillStore(self._engine, self.quotas, lambda: self.runs, self.events)
        self.executions = ExecutionStore(self._engine)
        self.runs = RunStore(
            self._engine,
            self.quotas,
            self.backfills,
            self.events,
            self.executions,
            lambda: self.components,
            encrypt,
            decrypt,
        )
        self.components = ComponentStore(
            self._engine,
            catalog,
            Hydrator(self._engine, catalog, decrypt=decrypt, relations=self.relations),
            encrypt,
            decrypt,
            self.quotas,
            self.relations,
            served_from=served_from,
        )
        self.insights = InsightStore(self._engine, catalog, self.components, self.runs, self.backfills, self.executions)

    @classmethod
    def from_settings(
        cls,
        catalog: Catalog | None = None,
        *,
        session_expiry: timedelta = timedelta(days=30),
        access_token_expiry: timedelta = timedelta(minutes=60),
        refresh_token_expiry: timedelta = timedelta(days=30),
        served_from: str | None = None,
    ) -> Store:
        """Build a Store with connection and encryption wired from runtime settings.

        The engine is the process engine, initialized from
        the ``postgres`` settings on first use — no prior ``init_engine``
        call is needed. Encryption reads ``INTERLOPER_ENCRYPTION_KEY``:
        when set, the derived cipher is attached so resources are encrypted
        at rest; when unset, the store has no cipher and resource
        persistence fails closed (raising rather than writing secrets in
        plaintext).

        This is the canonical constructor for every long-lived process (API,
        scheduler, runner, agent) — prefer it over ``Store(catalog)`` so the
        connection and crypto wiring stay consistent across entry points.

        The token lifetimes are read only when a token is issued, so a
        process that issues none (one that only checks them) can leave the
        defaults.

        Args:
            catalog: Catalog for hydration. Defaults to the
                settings-configured catalog.
            session_expiry: How long a login session stays valid, 30 days by default.
            access_token_expiry: How long an OAuth access token stays valid,
                60 minutes by default.
            refresh_token_expiry: How long an OAuth refresh token stays valid,
                30 days by default.
            served_from: The files the collection is served from, which makes
                it read-only; ``None`` for a collection the app edits.

        Returns:
            A configured Store.
        """
        from interloper_db.settings import EncryptionSettings, QuotaSettings

        catalog = catalog if catalog is not None else Catalog.from_settings()
        engine = engine_from_settings()
        quota_defaults = QuotaSettings.get()
        key = EncryptionSettings.get().key
        if not key:
            logger.warning(
                "INTERLOPER_ENCRYPTION_KEY is not configured; resource persistence will "
                "fail closed (writes are rejected rather than stored in plaintext). Set it "
                "to enable encrypted resources at rest."
            )
            return cls(
                catalog=catalog,
                engine=engine,
                quota_defaults=quota_defaults,
                session_expiry=session_expiry,
                access_token_expiry=access_token_expiry,
                refresh_token_expiry=refresh_token_expiry,
                served_from=served_from,
            )

        from interloper_db.crypto import make_cipher

        encrypt, decrypt = make_cipher(key)
        return cls(
            catalog=catalog,
            engine=engine,
            encrypt=encrypt,
            decrypt=decrypt,
            quota_defaults=quota_defaults,
            session_expiry=session_expiry,
            access_token_expiry=access_token_expiry,
            refresh_token_expiry=refresh_token_expiry,
            served_from=served_from,
        )

    @property
    def served_from(self) -> str | None:
        """The files the collection is served from, which makes it read-only.

        Returns:
            The files, comma-separated as given; ``None`` for a collection the
            app edits.
        """
        return self._served_from

    # -- Session policy --------------------------------------------------------

    @property
    def engine(self) -> Engine:
        """The engine this store operates on.

        Exposed for provisioning and tests; everything else reads and writes
        through the facets.

        Returns:
            The engine.
        """
        return self._engine

    def transaction(self) -> AbstractContextManager[Session]:
        """Run several store calls as one atomic unit of work.

        Returns:
            A context manager yielding the session the calls will share.
        """
        return transaction(self._engine)

    def shared_session(self) -> AbstractContextManager[Session]:
        """Let the store calls made in the block share one session, each still its own unit of work.

        Returns:
            A context manager yielding the session the calls will share; see
            :func:`~interloper_db.session.shared_session`.
        """
        return shared_session(self._engine)
