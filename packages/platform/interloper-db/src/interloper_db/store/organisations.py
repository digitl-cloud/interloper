"""Organisation persistence: the tenant every other facet scopes to.

Who belongs to an organisation is :mod:`~interloper_db.store.members`, who is
invited is :mod:`~interloper_db.store.invitations`.

Deleting an organisation reaches past its own row into every facet that
scopes to it. That is the tenant purge, not a hidden coupling: it is bulk
statements, ordered children-first, and no other method here crosses over.
"""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Engine, delete, update
from sqlmodel import col, select

from interloper_db.errors import ConflictError, NotFoundError
from interloper_db.models import (
    Component,
    ComponentRelation,
    Invitation,
    Organisation,
    Profile,
    Quota,
    Role,
    UserOrganisation,
)
from interloper_db.organisation_keys import MAX_LENGTH, derive_key, unique_key, validate_key
from interloper_db.session import commit, save, session_scope
from interloper_db.store.page import Page, PageQuery


class OrganisationQuery(PageQuery):
    """Which organisations a listing reads.

    Attributes:
        user_id: Keep the organisations this profile is a member of; ``None``
            keeps every organisation.
        include_deleted: Keep soft-deleted organisations too.
    """

    user_id: UUID | None = None
    include_deleted: bool = False


class OrganisationStore:
    """Store methods for organisations."""

    def __init__(self, engine: Engine) -> None:
        """Bind the facet to what it works through.

        Args:
            engine: Engine the facet opens its sessions on.
        """
        self._engine = engine

    def get(self, org_id: UUID) -> Organisation:
        """Get an organisation by ID; soft-deleted organisations read as missing.

        Args:
            org_id: Organisation UUID.

        Returns:
            The organisation row.

        Raises:
            NotFoundError: If no live organisation carries that id.
        """
        with session_scope(self._engine) as session:
            organisation = session.get(Organisation, org_id)
            if not organisation or organisation.deleted_at is not None:
                raise NotFoundError(f"Organisation {org_id} not found")
            return organisation

    def get_by_key(self, key: str) -> Organisation:
        """Get an organisation by its key; soft-deleted organisations read as missing.

        Args:
            key: The organisation's key.

        Returns:
            The organisation row.

        Raises:
            NotFoundError: If no live organisation carries that key.
        """
        with session_scope(self._engine) as session:
            organisation = session.exec(select(Organisation).where(Organisation.key == key)).first()
            if not organisation or organisation.deleted_at is not None:
                raise NotFoundError(f"Organisation {key!r} not found")
            return organisation

    def list(self, query: OrganisationQuery) -> Page[Organisation]:
        """List organisations, oldest first.

        Args:
            query: Whose organisations, whether soft-deleted ones count, and
                the window to read.

        Returns:
            The page of organisations.
        """
        statement = select(Organisation).order_by(col(Organisation.created_at), col(Organisation.id))
        if query.user_id is not None:
            members = select(UserOrganisation.organisation_id).where(UserOrganisation.user_id == query.user_id)
            statement = statement.where(col(Organisation.id).in_(members))
        if not query.include_deleted:
            statement = statement.where(col(Organisation.deleted_at).is_(None))
        with session_scope(self._engine) as session:
            return Page.read(session, statement, query)

    def create(self, name: str, creator_id: UUID | None = None, *, key: str | None = None) -> Organisation:
        """Create an organisation, optionally making the creator an admin.

        The key is derived from the name, or from the key asked for: free and
        not reserved, with a number appended when it is not (``acme``,
        ``acme-2``, ...). Keys of deleted organisations stay taken.

        Args:
            name: Organisation name.
            creator_id: Profile UUID of the creating user, who becomes an
                ``admin`` member; ``None`` (super-admin provisioning) creates
                an organisation with no members.
            key: The key to give it instead of the name's; ``None`` derives
                it from the name.

        Returns:
            The created Organisation row.
        """
        source = key or name
        with session_scope(self._engine) as session:
            stem = derive_key(source)[: MAX_LENGTH - len("-99999")]
            taken = set(session.exec(select(Organisation.key).where(col(Organisation.key).like(f"{stem}%"))))
            db_organisation = Organisation(name=name, key=unique_key(source, taken))
            session.add(db_organisation)
            session.flush()
            if creator_id is not None:
                session.add(
                    UserOrganisation(user_id=creator_id, organisation_id=db_organisation.id, role=Role.ADMIN.value)
                )
            save(session, db_organisation)
            return db_organisation

    def ensure(self, name: str, *, key: str, admin_id: UUID) -> Organisation:
        """Get the organisation a key names, creating it on first use, with a profile as its admin.

        When another organisation already took the key (a deleted one, or the
        key is reserved), the one created in its place carries a suffixed key;
        it is found again as the oldest organisation of that name the admin
        belongs to.

        Args:
            name: The organisation's name, used when it is created.
            key: The key that names it.
            admin_id: Profile UUID made an ``admin`` member when not a member yet.

        Returns:
            The organisation.
        """
        with session_scope(self._engine) as session:
            organisation = session.exec(
                select(Organisation).where(Organisation.key == key, col(Organisation.deleted_at).is_(None))
            ).first()
            if organisation is None:
                memberships = select(UserOrganisation.organisation_id).where(UserOrganisation.user_id == admin_id)
                organisation = session.exec(
                    select(Organisation)
                    .where(
                        Organisation.name == name,
                        col(Organisation.id).in_(memberships),
                        col(Organisation.deleted_at).is_(None),
                    )
                    .order_by(col(Organisation.created_at), col(Organisation.id))
                ).first()
            if organisation is not None and session.get(UserOrganisation, (admin_id, organisation.id)) is None:
                session.add(UserOrganisation(user_id=admin_id, organisation_id=organisation.id, role=Role.ADMIN.value))
                commit(session)
        return organisation if organisation is not None else self.create(name, creator_id=admin_id, key=key)

    def update(
        self, org_id: UUID, *, name: str | None = None, key: str | None = None, timezone: str | None = None
    ) -> Organisation:
        """Rename an organisation, change its key or its timezone.

        Renaming leaves the key alone: it is part of the addresses people have
        bookmarked and shared. A key that is malformed or reserved raises
        ``ConfigError`` from :func:`~interloper_db.organisation_keys.validate_key`.

        Args:
            org_id: Organisation UUID.
            name: New organisation name; ``None`` keeps the current one.
            key: New key; ``None`` keeps the current one.
            timezone: New IANA timezone name; ``None`` keeps the current one.

        Returns:
            The updated Organisation.

        Raises:
            ConflictError: If another organisation, deleted ones included, carries the key.
        """
        with session_scope(self._engine) as session:
            db_organisation = self.get(org_id)
            if name is not None:
                db_organisation.name = name
            if key is not None and key != db_organisation.key:
                validate_key(key)
                if session.exec(select(Organisation.id).where(Organisation.key == key)).first() is not None:
                    raise ConflictError(f"Key {key!r} is already taken")
                db_organisation.key = key
            if timezone is not None:
                db_organisation.timezone = timezone
            save(session, db_organisation)
            return db_organisation

    def delete(self, org_id: UUID) -> None:
        """Soft-delete an organisation: purge its payload, keep the ledger.

        The org row survives with ``deleted_at`` stamped, and so do its
        runs, events, and backfills — execution history and the usage
        ledger must stay attributable for billing, even after the org is
        gone. Everything sensitive or live is removed: components and
        their relations (encrypted credentials, client config), quota
        overrides, invitations, and memberships (which every token its
        members hold reached the organisation through); profiles
        whose last organisation it was are detached. Retained runs and
        backfills lose their component reference via the FK's SET NULL.
        Bulk statements — ordered children-first — so the cascade never
        depends on ORM-loaded state.

        Args:
            org_id: Organisation UUID.
        """
        with session_scope(self._engine) as session:
            db_organisation = self.get(org_id)
            for statement in (
                delete(ComponentRelation).where(col(ComponentRelation.org_id) == org_id),
                delete(Component).where(col(Component.org_id) == org_id),
                delete(Quota).where(col(Quota.org_id) == org_id),
                delete(Invitation).where(col(Invitation.organisation_id) == org_id),
                delete(UserOrganisation).where(col(UserOrganisation.organisation_id) == org_id),
                update(Profile).where(col(Profile.last_organisation_id) == org_id).values(last_organisation_id=None),
            ):
                session.connection().execute(statement)
            db_organisation.deleted_at = datetime.now(UTC)
            session.add(db_organisation)
            commit(session)
