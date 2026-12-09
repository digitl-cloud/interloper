"""Relation policy: validated writes to the relation table and the guards around them.

A row says that one component, under a relation its class declares, points
at another, and that declaration is the contract. The
vocabulary resolves by the row's qualified key, since a source-owned asset's
declaration lives on the source that owns it, with the kind's anchor as the
drift fallback. Every write asks the declared
:class:`~interloper.component.relation.Relation` whether it accepts the
candidate, so the database enforces exactly what the framework enforces in
memory: the declared kinds, and the identity the declared keys expect
(bare, qualified or wildcard). No component fills its own relation, and a
bare key stays inside the owner's own source instance, which identities
alone cannot tell apart. A single-valued relation holds one row and repoints
on rewrite; a ``many`` relation accumulates. A non-optional relation cannot be
emptied, only repointed, except an asset's automatic relation: a row is a
curation, and an automatic relation holding none reads what core's
``Relation.matches`` finds in the organisation, never written. Reading what
a relation holds, rows and matches alike, is the organisation's
:class:`~interloper_db.store.collection.Collection`'s job.
Every write takes the ``from`` row's lock, so the guards cannot be read around
concurrently. Rows are stamped with the
denormalized ``org_id``/``from_kind``/``to_kind`` triple the composite
foreign keys verify.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from uuid import UUID

import interloper as il
from interloper.catalog import Catalog
from interloper.errors import ConfigError
from pydantic import Field
from sqlalchemy import Engine
from sqlmodel import Session, select

from interloper_db.errors import NotFoundError, ReadOnlyError
from interloper_db.models import Component, ComponentRelation
from interloper_db.session import commit, session_scope
from interloper_db.store.page import MAX_PAGE_SIZE, PageQuery

# One relation binding: the destination component id.
Binding = UUID


class RelationQuery(PageQuery):
    """Which of an organisation's relations a listing reads.

    Unlike other listings, leaving ``limit`` out reads the whole matching set,
    over HTTP too: automatic edges are derived on each read, so every page
    costs the whole derivation, and a reader that wants them all reads them
    in one page rather than paying it once per page.

    Attributes:
        limit: How many relations to read; ``None`` reads them all.
        relation: Keep the rows of this relation; ``None`` keeps every relation.
        from_kind: Keep relations whose source is of this kind.
        to_kind: Keep relations whose destination is of this kind.
        to_id: Keep relations pointing at any of these components.
    """

    limit: int | None = Field(default=None, ge=1, le=MAX_PAGE_SIZE)
    relation: str | None = None
    from_kind: str | None = None
    to_kind: str | None = None
    to_id: list[UUID] | None = None

    def keeps(self, edge: Edge) -> bool:
        """Whether one edge passes this query's filters, its window aside.

        Args:
            edge: The edge, a stored row or an automatic one.

        Returns:
            True when the edge has the relation, the endpoint kinds and one
            of the destinations the query names; a filter left unset keeps
            every edge.
        """
        return (
            (not self.relation or edge.relation == self.relation)
            and (not self.from_kind or edge.from_kind == self.from_kind)
            and (not self.to_kind or edge.to_kind == self.to_kind)
            and (not self.to_id or edge.to_id in {str(to_id) for to_id in self.to_id})
        )


@dataclass(frozen=True, slots=True)
class Edge:
    """One binding between two components: ``from_id``'s component binds ``to_id``'s under ``relation``.

    For assets, ``from_id`` reads ``to_id``: the first is the downstream and
    the second its upstream. An edge is either stored or matched by an
    automatic relation; both read the same.

    Attributes:
        from_id: The component that binds, as canonical text.
        relation: The relation's name.
        to_id: The component it binds, as canonical text.
        from_kind: The kind of the component that binds.
        to_kind: The kind of the component it binds.
    """

    from_id: str
    relation: str
    to_id: str
    from_kind: str
    to_kind: str

    @classmethod
    def from_row(cls, row: ComponentRelation) -> Edge:
        """Describe a stored relation row as an edge.

        Args:
            row: The stored row, which carries both kinds itself.

        Returns:
            The edge, its ids as canonical text.
        """
        return cls(str(row.from_id), row.relation, str(row.to_id), row.from_kind, row.to_kind)


class RelationStore:
    """Store methods for validated relation writes and the guards around them."""

    def __init__(self, engine: Engine, catalog: Catalog, *, served_from: str | None = None) -> None:
        """Bind the facet to what it works through.

        Args:
            engine: Engine the facet opens its sessions on.
            catalog: Catalog its relation vocabulary resolves against.
            served_from: The files the collection is served from, which
                refuses every relation the app asks to add or remove; ``None``
                for a collection the app edits.
        """
        self._engine = engine
        self._catalog = catalog
        self._served_from = served_from

    # -- Public API ------------------------------------------------------------

    def add(self, component_id: UUID, *, relation: str, to_id: UUID) -> ComponentRelation:
        """Bind one component to another under a relation its class declares.

        A ``many`` relation accumulates; a single-valued one repoints, so
        rebinding it needs no :meth:`delete` first. Re-adding a row that is
        already there returns it untouched. An undeclared relation, a missing or
        cross-org endpoint and a target the declared relation refuses all
        propagate from the checks this delegates to (:meth:`_lock`,
        :meth:`_relation`, :meth:`_resolve`).

        Args:
            component_id: The component the row goes from.
            relation: The relation, which the component's class must declare.
            to_id: The component the row points at. Must belong to the same
                organisation.

        Returns:
            The relation row (created, repointed, or already present).
        """
        with session_scope(self._engine) as session:
            self._refuse_served()
            src = self._lock(component_id)
            declared = self._relation(src, relation)
            dst = self._resolve(src, declared, relation, to_id)
            existing = self._rows(src.id, relation)
            if match := next((row for row in existing if row.to_id == dst.id), None):
                return match
            if not declared.many:
                for row in existing:
                    session.delete(row)
                session.flush()
            row = self._insert(src, dst, relation)
            commit(session)
            return row

    def delete(self, component_id: UUID, *, relation: str, to_id: UUID) -> ComponentRelation | None:
        """Detach one component from another under one of its relations.

        Takes the ``from`` row's lock before reading the rows, so the
        non-optional guard below cannot be read around by a concurrent write.
        A missing component propagates as a ``NotFoundError`` from
        :meth:`_lock`.

        Unlike every other write path this takes no undeclared-relation guard,
        deliberately: a relation the class no longer declares is exactly the row
        someone needs to clear, and refusing it would leave the component
        unloadable with no way out.

        Args:
            component_id: The component the row goes from.
            relation: The relation the row belongs to.
            to_id: The component the removed row points at. A row that isn't
                there is a no-op.

        Returns:
            The removed row, or ``None`` when none was there.

        Raises:
            ConfigError: If the row is the last one of a non-optional
                relation, which may be repointed but not emptied.
        """
        with session_scope(self._engine) as session:
            self._refuse_served()
            src = self._lock(component_id)
            rows = self._rows(src.id, relation)
            row = next((candidate for candidate in rows if candidate.to_id == to_id), None)
            if row is None:
                return None
            declared = self._vocabulary(src).get(relation)
            if len(rows) == 1 and declared is not None and not declared.optional and not self._automatic(src, declared):
                raise ConfigError(
                    f"'{src.key}'.{relation} is non-optional and cannot be emptied; "
                    f"repoint it or remove the dependent component instead"
                )
            session.delete(row)
            commit(session)
            return row

    def clear(self, src: Component, relations: Sequence[str]) -> None:
        """Remove every row of these relations, required or not, whatever the collection's mode.

        Part of the caller's transaction. It bypasses the read-only refusal
        and the guard on a required relation, so it serves only the writer of
        a collection served from files, which binds every relation exactly as
        the file says.

        Args:
            src: The component whose rows are removed.
            relations: The relations to empty.
        """
        with session_scope(self._engine) as session:
            for relation in relations:
                for row in self._rows(src.id, relation):
                    session.delete(row)
            session.flush()

    def sync(self, src: Component, bindings: Mapping[str, Sequence[Binding]] | None) -> None:
        """Replace the relation names present in *bindings* (empty list clears).

        Part of the caller's transaction. Takes the source row's lock, like every other write path, so two
        concurrent replacements of one name cannot interleave their deletes
        and inserts. An undeclared name and a destination the declared
        relation refuses both propagate from the checks this delegates to
        (:meth:`_relation`, :meth:`_resolve`).

        Args:
            src: Source component whose relations are replaced.
            bindings: Destination ids to install, keyed by relation name. Only
                the names present are touched, each replaced wholesale.
                None leaves every relation untouched.
        """
        if not bindings:
            return
        src = self._lock(src.id)
        with session_scope(self._engine) as session:
            self._replace(session, src, bindings)

    def _replace(self, session: Session, src: Component, bindings: Mapping[str, Sequence[Binding]]) -> None:
        """Replace each named relation's edges, in the session :meth:`sync` holds the row's lock in.

        Args:
            session: The open session.
            src: The locked source row.
            bindings: Destination ids to install, keyed by relation name.

        Raises:
            ConfigError: If a single-valued name is given several
                destinations, or if the replacement would empty a
                non-optional relation.
        """
        for name, dst_ids in bindings.items():
            relation = self._relation(src, name)
            if not relation.many and len(dst_ids) > 1:
                raise ConfigError(f"'{src.key}'.{name} is single-valued and takes one target at a time")
            existing = self._rows(src.id, name)
            # Gated on existing rows so the message names what happened: an
            # update that clears a bound name is a removal; a name left
            # unbound is caught by `_require_bound` once every name is synced.
            if existing and not dst_ids and not relation.optional:
                raise ConfigError(
                    f"'{src.key}'.{name} is non-optional and cannot be emptied; "
                    f"repoint it or remove the dependent component instead"
                )
            kept = set(dst_ids)
            for row in existing:
                if row.to_id not in kept:
                    session.delete(row)
            session.flush()
            held = {row.to_id for row in existing if row.to_id in kept}
            for to_id in dst_ids:
                if to_id in held:
                    continue
                held.add(to_id)
                self._insert(src, self._resolve(src, relation, name, to_id), name)

    def check_bound(self, src: Component) -> None:
        """Refuse a row that leaves a relation its class declares non-optional unbound.

        The class declaration is what the row's code runs against: a Slack
        hook without its connection, a source without its connection, would
        only fail where it fires or runs. Checked after every save, so a row
        that predates the guard is caught on its next save too.

        Args:
            src: Component row whose relations are checked.

        Raises:
            ConfigError: If a non-optional relation has no row.
        """
        for name, relation in self._vocabulary(src).items():
            if not relation.optional and not self._automatic(src, relation) and not self._rows(src.id, name):
                raise ConfigError(f"'{src.key}'.{name} is required: bind a {' or '.join(relation.kinds)}")

    def detaches(self, referrer: Component, relation_row: ComponentRelation) -> bool:
        """Whether an edge detaches (rather than blocks) when its destination is deleted.

        Consults the referrer's own vocabulary, where ``on_delete`` is the
        sole authority: only a name declared ``on_delete="detach"`` detaches.
        Whether the name is ``optional`` is a separate question, about leaving
        it unbound or emptying it, and does not license deleting a target the
        referrer holds. Anything unresolvable (an undeclared name, a drifted
        key) blocks, keeping the guard fail-closed.

        Args:
            referrer: Referrer row holding the edge.
            relation_row: Edge whose destination is about to be deleted.

        Returns:
            True if the edge may be detached, False if it blocks the deletion.
        """
        relation = self._vocabulary(referrer).get(relation_row.relation)
        if relation is None:
            return False
        return relation.on_delete == "detach"

    # -- Internals -------------------------------------------------------------

    def _refuse_served(self) -> None:
        """Refuse a relation change the app asks of a collection its files serve.

        Raises:
            ReadOnlyError: If the collection is served from files.
        """
        if self._served_from is not None:
            raise ReadOnlyError(f"The collection is served from {self._served_from}: change it there")

    @staticmethod
    def _automatic(src: Component, relation: il.Relation) -> bool:
        """Whether a component row's relation is automatic, so leaving it without a row is no gap.

        Args:
            src: Component row declaring the relation.
            relation: The declared relation.

        Returns:
            True for an asset's `automatic` relation, which reads the assets
            its keys match while it holds no row.
        """
        return src.kind == "asset" and relation.automatic

    def _vocabulary(self, row: Component) -> dict[str, il.Relation]:
        """The relation vocabulary governing a component row.

        Args:
            row: Component row whose vocabulary is resolved.

        Returns:
            The declared relations keyed by name, read from the owning
            source's declaration for a source-owned asset. Empty when nothing
            resolves.
        """
        return self._catalog.vocabulary(row.kind, row.qualified_key)

    def _relation(self, src: Component, name: str) -> il.Relation:
        """The relation a row's class declares under *name*.

        Args:
            src: Component row whose class declares the relation.
            name: Relation name to look up.

        Returns:
            The declared relation.

        Raises:
            ConfigError: If the row's class declares no relation of that name.
        """
        vocabulary = self._vocabulary(src)
        if name not in vocabulary:
            raise ConfigError(
                f"'{src.key}' ({src.kind}) declares no relation '{name}' (declared: {sorted(vocabulary)})"
            )
        return vocabulary[name]

    def _resolve(self, src: Component, relation: il.Relation, name: str, to_id: UUID) -> Component:
        """Load a relation destination and check the declared relation accepts it.

        Two rules the identity match cannot see are checked here. A component
        never fills its own relation, whatever the declared keys match. And a
        bare declared key names an asset of the owner's *own* source
        instance, while identities carry only the catalog key of the owning
        source: two instances of one source have the same identity, so the
        instance is compared by parent row. Any other kind is keyed globally
        (see `Relation.accepts`), so a bare key there scopes nothing.

        Args:
            src: Source component the relation originates from.
            relation: Declared relation the destination must satisfy.
            name: Relation name, used for error messages.
            to_id: Destination component to resolve.

        Returns:
            The destination row, accepted by the relation.

        Raises:
            NotFoundError: If the destination is missing or belongs to another
                organisation.
            ConfigError: If the destination is the source itself, if the
                relation does not accept the destination's kind or identity,
                or if a sibling relation is pointed at another source
                instance's component.
        """
        with session_scope(self._engine) as session:
            dst = session.get(Component, to_id)
        if dst is None or dst.org_id != src.org_id:
            raise NotFoundError(f"Component {to_id} not found (relation '{name}')")
        if dst.id == src.id:
            raise ConfigError(f"'{src.key}'.{name} cannot point at the component itself")
        if not relation.accepts(dst.kind, dst.identity, owner=src.identity):
            raise ConfigError(
                f"'{src.key}'.{name} does not accept {dst.kind} '{dst.key}' "
                f"(declared: kind {relation.kinds}, key {relation.keys or 'any'})"
            )
        if relation.local and dst.kind == "asset" and src.parent_id is not None and dst.parent_id != src.parent_id:
            raise ConfigError(f"'{src.key}'.{name} names a sibling; '{dst.key}' belongs to another source instance")
        return dst

    def _lock(self, component_id: UUID) -> Component:
        """Load the source row of a write, holding it for the transaction.

        The row lock serializes concurrent writes to the same source, so two
        rebinds of one single-valued name cannot both read an empty edge set
        and both insert. Every write path goes through here.

        Args:
            component_id: Source component the write originates from.

        Returns:
            The source row, locked.

        Raises:
            NotFoundError: If the component does not exist.
        """
        with session_scope(self._engine) as session:
            src = session.exec(select(Component).where(Component.id == component_id).with_for_update()).first()
            if src is None:
                raise NotFoundError(f"Component {component_id} not found")
            return src

    def _rows(self, from_id: UUID, name: str) -> list[ComponentRelation]:
        """The edges a component currently holds under one relation name.

        Args:
            from_id: Source component the edges originate from.
            name: Relation name the edges are filed under.

        Returns:
            The matching edge rows, in no guaranteed order.
        """
        statement = select(ComponentRelation).where(
            ComponentRelation.from_id == from_id, ComponentRelation.relation == name
        )
        with session_scope(self._engine) as session:
            return list(session.exec(statement).all())

    def _insert(self, src: Component, dst: Component, name: str) -> ComponentRelation:
        """Add one edge, stamping the denormalized org/kind triple from the rows.

        Args:
            src: Source component the relation originates from.
            dst: Destination component the relation points at.
            name: Relation name to file the edge under.

        Returns:
            The pending edge (added to the session, not flushed).
        """
        row = ComponentRelation(
            from_id=src.id,
            relation=name,
            to_id=dst.id,
            org_id=src.org_id,
            from_kind=src.kind,
            to_kind=dst.kind,
        )
        with session_scope(self._engine) as session:
            session.add(row)
        return row
