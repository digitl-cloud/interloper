"""Store: the framework's persistence layer and the facets it is made of."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import timedelta
from uuid import UUID

from interloper.catalog import Catalog
from sqlalchemy import Engine
from sqlmodel import Session

from interloper_db.engine import engine_from_settings, get_engine
from interloper_db.session import shared_session, transaction
from interloper_db.settings import QuotaSettings
from interloper_db.store.backfills import BackfillStore
from interloper_db.store.collection import Collection
from interloper_db.store.components import ComponentStore
from interloper_db.store.conversations import ConversationStore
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


class Store:
    """Framework-level persistence layer.

    Bridges catalog definitions and database rows to build and persist
    interloper components. The store owns the engine, the catalog and the
    session policy; each entity is a facet reached through it:
    ``store.components``, ``store.runs``, ``store.members`` and so on.
    ``store.collection(org_id)`` builds live components of one organisation
    through a :class:`~interloper_db.store.collection.Collection`.

    Attributes:
        profiles: Who a person is.
        organisations: The tenants.
        members: Who belongs to an organisation, with which role.
        invitations: Memberships not yet accepted.
        tokens: The secrets a user authenticates with: login sessions, personal and OAuth access tokens.
        oauth: The OAuth clients and the codes and refresh tokens they are granted.
        conversations: A member's conversations with the agent.
        components: Component CRUD and catalog status, for every kind.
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
            catalog: Catalog the stored components resolve and build against.
            engine: Database engine the store operates on. Defaults to the
                already-initialized process engine.
            encrypt: Encrypts a serialised resource payload; ``None`` when
                encryption is off, which stores sensitive payloads in plaintext.
            decrypt: Decrypts a stored resource payload; ``None`` when
                encryption is off.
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
            self.collection,
        )
        self.components = ComponentStore(
            self._engine,
            catalog,
            encrypt,
            decrypt,
            self.quotas,
            self.relations,
            self.collection,
            served_from=served_from,
        )
        self.insights = InsightStore(
            self._engine, catalog, self.components, self.runs, self.backfills, self.executions, self.collection
        )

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
        call is needed. The cipher is the ``encryption`` settings': sensitive
        resources are encrypted at rest while encryption is on, and stored in
        plaintext while it is off. Encryption on needs the key: without one
        this refuses with the :class:`~interloper.errors.ConfigError` naming
        it, so a process holding the store does not start.

        This is the canonical constructor for every long-lived process (API,
        scheduler, runner, agent) — prefer it over ``Store(catalog)`` so the
        connection and crypto wiring stay consistent across entry points.

        The token lifetimes are read only when a token is issued, so a
        process that issues none (one that only checks them) can leave the
        defaults.

        Args:
            catalog: Catalog the stored components resolve and build
                against. Defaults to the settings-configured catalog.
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

        encrypt, decrypt = EncryptionSettings.get().cipher() or (None, None)
        return cls(
            catalog=catalog if catalog is not None else Catalog.from_settings(),
            engine=engine_from_settings(),
            encrypt=encrypt,
            decrypt=decrypt,
            quota_defaults=QuotaSettings.get(),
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

    def collection(self, org_id: UUID) -> Collection:
        """Take a new collection over an organisation's components.

        Args:
            org_id: The organisation.

        Returns:
            A collection reading the organisation afresh, never shared between calls.
        """
        return Collection(self._engine, self._catalog, org_id, decrypt=self._decrypt)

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
