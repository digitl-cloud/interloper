"""The organisation's components as a core collection: named from rows, built by unit when loaded."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Sequence
from typing import Any
from uuid import UUID

import interloper as il
from interloper.catalog import Catalog
from interloper.errors import ConfigError
from interloper.telemetry import attributes
from interloper.telemetry.tracer import tracer
from pydantic import ValidationError
from sqlalchemy import Engine, func, or_
from sqlalchemy import select as sa_select
from sqlalchemy.orm import aliased
from sqlmodel import col, select

from interloper_db.errors import ComponentLoadError, NotFoundError
from interloper_db.models import Component, ComponentRelation
from interloper_db.session import session_scope
from interloper_db.store.collection.ref import ComponentRef
from interloper_db.store.collection.status import ComponentStatus
from interloper_db.store.page import Page
from interloper_db.store.relations import Edge, RelationQuery

BoundIds = dict[str, dict[str, list[str]]]
"""Target ids by the id of the component whose relation rows name them, then by relation name."""


class Collection(il.Collection):
    """The components of one organisation, named from rows and built only when loaded.

    The organisation is read in two statements, each once per collection:
    the component rows, each named by a `ComponentRef` whatever its status,
    then the relation rows. A member is the instance when this collection
    holds it built, else its ref. A key the catalog no longer resolves is
    never a member, though ``refs`` lists its ref and ``get`` answers it. A
    collection is a snapshot: a caller that needs the rows as they are later
    takes a new one.

    `load` builds by unit, a source with its assets and any other component
    alone, in one statement per call, through core's `Spec` reader: what a
    unit's relations name outside it stays a ref, built by the read that
    needs it, so a component that no longer builds fails only the reads that
    build it, as a `ComponentLoadError`. `edges` lists the relations in
    effect from the organisation read alone, building nothing.
    """

    def __init__(
        self,
        engine: Engine,
        catalog: Catalog,
        org_id: UUID,
        *,
        decrypt: Callable[[bytes], bytes] | None = None,
    ) -> None:
        """Make an empty collection over one organisation.

        Args:
            engine: The database engine the rows are read through.
            catalog: The catalog whose definitions the keys resolve against.
            org_id: The organisation whose components this collection holds.
            decrypt: Decrypts a stored secret payload, ``None`` when encryption
                is off; read by `load` only, for the rows of the units it builds.
        """
        super().__init__()
        self._engine = engine
        self._catalog = catalog
        self._org_id = org_id
        self._decrypt = decrypt
        self._refs: dict[str, ComponentRef] = {}
        self._organisation_refs: list[ComponentRef] | None = None
        self._relations: tuple[list[Edge], BoundIds] | None = None

    # -- Reading ---------------------------------------------------------------

    @property
    def catalog(self) -> Catalog:
        """The catalog this collection's keys resolve against.

        Returns:
            The catalog passed at construction.
        """
        return self._catalog

    def refs(self, ids: Iterable[str] | None = None) -> list[ComponentRef]:
        """Name the organisation's components, or some of them, whatever their status, reading no payload.

        Without ids, every component is read once per collection, by the
        organisation's first statement. Given ids are answered from the refs
        this collection already read; while the organisation is unread, those
        it does not know yet are read in one statement over those ids alone.

        Args:
            ids: The ids to name, in any spelling of their UUIDs; ``None``
                names every component.

        Returns:
            Without *ids*, one ref per component row, in no particular order.
            With *ids*, the ref of each, in the order given, leaving out an id
            absent, of another organisation, or that is no UUID.
        """
        if ids is None:
            if self._organisation_refs is None:
                self._organisation_refs = self._read_refs()
            return self._organisation_refs
        canonical = [self._canonical(component_id) for component_id in ids]
        if self._organisation_refs is None:
            unknown = [component_id for component_id in dict.fromkeys(canonical) if component_id not in self._refs]
            if unknown:
                self._read_refs(unknown)
        return [self._refs[component_id] for component_id in canonical if component_id in self._refs]

    def get(self, component_id: str) -> il.Component | ComponentRef | None:
        """Look one component up without building it.

        Args:
            component_id: The component's id, in any spelling of its UUID.

        Returns:
            The instance when held, else its ref: one this collection already
            read, else one read by a single-row statement while the
            organisation is unread. ``None`` for an id absent, of another
            organisation, or that is no UUID.
        """
        component_id = self._canonical(component_id)
        held = self._held.get(component_id)
        if held is not None:
            return held
        ref = self._refs.get(component_id)
        if ref is not None or self._organisation_refs is not None:
            return ref
        refs = self._read_refs([component_id])
        return refs[0] if refs else None

    def ref(self, row: Component) -> ComponentRef:
        """Name a loaded row, building its ref once per collection.

        A page of runs names a handful of targets many times over; each is
        named once, and `refs` and `get` answer with that ref after. The row
        must read as this collection reads the database: a row the caller has
        just written is named afresh with `ComponentRef.from_row`.

        Args:
            row: The component row, its parent loaded when it has one.

        Returns:
            The ref this collection holds for the row's id, built from the row
            when it holds none yet.
        """
        component_id = str(row.id)
        ref = self._refs.get(component_id)
        if ref is None:
            ref = self._refs[component_id] = ComponentRef.from_row(row, self)
        return ref

    def __iter__(self) -> Iterator[il.Component | ComponentRef]:
        """Iterate the members.

        Yields:
            Each component whose key the catalog resolves: the instance when
            held, else its ref.
        """
        for ref in self.refs():
            if ref.status is ComponentStatus.OK:
                yield self._held.get(ref.id) or ref

    def bound_ids(self, component_id: str, relation: str) -> list[str]:
        """The ids one member's relation rows name, building nothing.

        Rows are the stored truth, so a member this collection holds answers
        from its rows too, whatever its instance was rebound to since: the
        listing, the upstream sources narrowing a match and every other
        reader of bindings read one source.

        Args:
            component_id: The member's id.
            relation: The relation name.

        Returns:
            The target ids, in id order; empty when the member holds no row
            under the relation.
        """
        _, bound = self._relation_rows()
        return list(bound.get(component_id, {}).get(relation, []))

    def edges(self, query: RelationQuery) -> Page[Edge]:
        """List the relations in effect: every relation row, and the edges automatic relations match.

        An asset member's relation that is `il.Relation.automatic` and holds
        no row lists an edge to each asset core's rule matches for it
        (`il.Relation.matches`), enabled or not: a single-valued relation
        lists every match, since only a DAG refuses several. The listing is
        read from the organisation's two statements, so it builds nothing,
        decrypts nothing and never fails on a component that no longer
        builds; a drifted component keeps its rows and matches nothing.

        Args:
            query: The relation name, endpoint kinds and destinations to keep,
                and the window to read.

        Returns:
            The window of edges ordered by ``(from_id, relation, to_id)``,
            with the size of the whole listing.
        """
        rows, _ = self._relation_rows()
        listed = [edge for edge in rows if query.keeps(edge)]
        if query.from_kind in (None, "asset") and query.to_kind in (None, "asset"):
            listed.extend(edge for edge in self._automatic_edges(query.relation) if query.keeps(edge))
        listed.sort(key=lambda edge: (edge.from_id, edge.relation, edge.to_id))
        return Page.window(listed, query)

    def load(self, *component_ids: str) -> list[il.Component]:
        """Build components by id, each with its unit, reading what this collection does not hold in one statement.

        An id's unit is its source when it is an owned asset, else itself; a
        source is built with every asset it stores. Each unit is rebuilt by
        core's `Spec` reader from its rows: its config (decrypted for these
        rows only), its assets, and every relation row as a reference, which
        resolves to a sibling inside the unit and otherwise to what `get`
        answers, a ref unless already held. What a unit owns joins the
        identity map with it, so an id loads once per collection. A read
        opens one span, which names the id only when it reads one: a
        relation's matches load in one call, however many there are.

        Args:
            *component_ids: The ids to load, in any spelling of their UUIDs.

        Returns:
            The components, in argument order.

        Raises:
            NotFoundError: If an id names no component of this organisation,
                as this collection read it (an asset stored after its source
                was loaded here is not found either), or is no UUID.
        """
        canonical = [self._canonical(component_id) for component_id in component_ids]
        unread = list(dict.fromkeys(component_id for component_id in canonical if component_id not in self._held))
        if unread:
            span_attributes = {attributes.TARGET_ID: unread[0]} if len(unread) == 1 else {}
            with tracer().start_as_current_span("interloper.store.load", attributes=span_attributes):
                rows, bound = self._read_units(unread)
                children: dict[UUID, list[Component]] = {}
                for row in rows:
                    if row.parent_id is not None:
                        children.setdefault(row.parent_id, []).append(row)
                for row in rows:
                    if row.parent_id is None and str(row.id) not in self._held:
                        self._build(row, children.get(row.id, []), bound)
            absent = [component_id for component_id in unread if component_id not in self._held]
            if absent:
                raise NotFoundError(f"Component {', '.join(absent)} not found")
        return [self._held[component_id] for component_id in canonical]

    # -- Internals -------------------------------------------------------------

    @staticmethod
    def _canonical(component_id: str) -> str:
        """An id as this collection keys it, whatever the caller's spelling of the UUID.

        Args:
            component_id: The id as the caller gave it.

        Returns:
            The UUID's canonical text (lowercase, hyphenated); a string that
            is no UUID as given, which names no row.
        """
        try:
            return str(UUID(component_id))
        except ValueError:
            return component_id

    @staticmethod
    def _row_ids(component_ids: Iterable[str]) -> list[UUID]:
        """The row ids some ids name, leaving out those that are no UUID.

        Args:
            component_ids: The ids, in any spelling of their UUIDs.

        Returns:
            Each UUID, in the order given.
        """
        row_ids = []
        for component_id in component_ids:
            try:
                row_ids.append(UUID(component_id))
            except ValueError:
                continue
        return row_ids

    def _read_refs(self, component_ids: Sequence[str] | None = None) -> list[ComponentRef]:
        """Read the refs of the organisation's components, or of some, in one statement, decrypting nothing.

        Each ref joins this collection, the first read of an id winning, so
        `get`, `refs` and the iteration answer one object per id.

        Args:
            component_ids: Read only these components; one that is no UUID
                names no row, and ids none of which is a UUID send no
                statement. ``None`` reads every one.

        Returns:
            One ref per row read, in no particular order.
        """
        parent = aliased(Component)
        statement = (
            sa_select(*ComponentRef.columns(Component, parent))
            .outerjoin(parent, col(parent.id) == col(Component.parent_id))
            .where(col(Component.org_id) == self._org_id)
        )
        if component_ids is not None:
            row_ids = self._row_ids(component_ids)
            if not row_ids:
                return []
            statement = statement.where(col(Component.id).in_(row_ids))
        with session_scope(self._engine) as session:
            rows = session.connection().execute(statement).all()
        return [self._refs.setdefault(ref.id, ref) for ref in ComponentRef.from_rows(rows, self)]

    def _read_units(self, component_ids: list[str]) -> tuple[list[Component], BoundIds]:
        """Read the units of some ids, their relation rows and their targets' refs, in one statement.

        Each target's ref joins this collection, the first read of an id
        winning, so `get` answers it during the build without a statement.

        Args:
            component_ids: The ids whose units to read; one that is no UUID
                names no row.

        Returns:
            The rows of the units (each unit's own row and its children), in
            creation order, and the targets of their relation rows, each
            relation's in id order.
        """
        units = sa_select(func.coalesce(col(Component.parent_id), col(Component.id))).where(
            col(Component.org_id) == self._org_id, col(Component.id).in_(self._row_ids(component_ids))
        )
        target, target_parent = aliased(Component), aliased(Component)
        statement = (
            select(Component, col(ComponentRelation.relation), *ComponentRef.columns(target, target_parent))
            .outerjoin(ComponentRelation, col(ComponentRelation.from_id) == col(Component.id))
            .outerjoin(target, col(target.id) == col(ComponentRelation.to_id))
            .outerjoin(target_parent, col(target_parent.id) == col(target.parent_id))
            .where(
                col(Component.org_id) == self._org_id,
                or_(col(Component.id).in_(units), col(Component.parent_id).in_(units)),
            )
            .order_by(col(Component.created_at), col(ComponentRelation.relation), col(ComponentRelation.to_id))
        )
        with session_scope(self._engine) as session:
            result = session.exec(statement).all()
        rows: dict[UUID, Component] = {}
        bound: BoundIds = {}
        targets: dict[UUID, Sequence[Any]] = {}
        for row, relation, *target_columns in result:
            rows.setdefault(row.id, row)
            if relation is not None:
                bound.setdefault(str(row.id), {}).setdefault(relation, []).append(str(target_columns[0]))
                targets.setdefault(target_columns[0], target_columns)
        for ref in ComponentRef.from_rows(targets.values(), self):
            self._refs.setdefault(ref.id, ref)
        return list(rows.values()), bound

    def _build(self, row: Component, children: list[Component], bound: BoundIds) -> None:
        """Build one unit through core's `Spec` reader and hold it with what it owns.

        A refusal of the unit's rows (a key the catalog no longer resolves, an
        asset the source no longer declares, a config its class refuses)
        raises as `ComponentLoadError`; anything else raises as itself.

        Args:
            row: The unit's own row, parentless.
            children: The rows of the assets the unit owns.
            bound: The targets of the unit's relation rows.
        """
        try:
            init = self._init(row, il.ComponentIdentity(None, row.key), bound)
            assets = {
                child.key: {"id": str(child.id), **self._init(child, il.ComponentIdentity(row.key, child.key), bound)}
                for child in children
            }
            if assets:
                init["assets"] = assets
            spec = il.Spec(key=row.key, id=str(row.id), init=init)
            component = il.Component.from_spec(spec, self._catalog, collection=self)
        except (ValidationError, ConfigError) as error:
            load_error = ComponentLoadError.from_exception(row.kind, row.key, row.id, error)
            raise load_error from error
        self._hold(component)
        for child in component.owned:
            self._hold(child)

    def _init(self, row: Component, identity: il.ComponentIdentity, bound: BoundIds) -> dict[str, Any]:
        """The init a row's spec carries: its config, then each of its relations as references.

        A relation the row's class declares ``many`` is a list; any other is
        one reference, or a list when several rows name it, which the
        reader's binding refuses rather than this dropping one.

        Args:
            row: The component row.
            identity: The row's identity, which finds the class declaring
                its relations.
            bound: The targets of the unit's relation rows.

        Returns:
            The init payload.
        """
        init = row.read_config(self._decrypt)
        vocabulary = self._catalog.vocabulary(row.kind, str(identity))
        for name, target_ids in bound.get(str(row.id), {}).items():
            references = [il.Spec.reference(target_id) for target_id in target_ids]
            declared = vocabulary.get(name)
            many = declared is not None and declared.many
            init[name] = references if many or len(references) > 1 else references[0]
        return init

    def _relation_rows(self) -> tuple[list[Edge], BoundIds]:
        """Every relation row of the organisation, read once, by its second statement.

        Returns:
            The rows as edges, ordered by ``(from_id, relation, to_id)``, and
            the target ids they name.
        """
        if self._relations is None:
            statement = (
                sa_select(
                    col(ComponentRelation.from_id),
                    col(ComponentRelation.relation),
                    col(ComponentRelation.to_id),
                    col(ComponentRelation.from_kind),
                    col(ComponentRelation.to_kind),
                )
                .where(col(ComponentRelation.org_id) == self._org_id)
                .order_by(col(ComponentRelation.from_id), col(ComponentRelation.relation), col(ComponentRelation.to_id))
            )
            with session_scope(self._engine) as session:
                rows = session.connection().execute(statement).all()
            edges = [
                Edge(str(from_id), relation, str(to_id), from_kind, to_kind)
                for from_id, relation, to_id, from_kind, to_kind in rows
            ]
            bound: BoundIds = {}
            for edge in edges:
                bound.setdefault(edge.from_id, {}).setdefault(edge.relation, []).append(edge.to_id)
            self._relations = edges, bound
        return self._relations

    def _automatic_edges(self, relation_name: str | None) -> Iterator[Edge]:
        """The edges the asset members' automatic relations match, for each relation holding no row.

        The vocabulary is read once per distinct identity, since every
        member of one identity declares the same relations.

        Args:
            relation_name: Keep only this relation; ``None`` keeps every one.

        Yields:
            One edge per match, by owner and relation.
        """
        for identity, members in self.assets_by_identity().items():
            for name, relation in self._catalog.vocabulary("asset", str(identity)).items():
                if not relation.automatic or (relation_name and name != relation_name):
                    continue
                for _, owner in members:
                    if self.bound_ids(owner.id, name):
                        continue
                    for match in relation.matches(owner, self):
                        yield Edge(owner.id, name, match.id, "asset", "asset")
