"""The organisation's components as a core collection: named from rows, built by unit when loaded."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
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
from interloper_db.store.components.base import ComponentOutline, ComponentStatus
from interloper_db.store.page import Page
from interloper_db.store.relations import Edge, RelationQuery

BoundIds = dict[str, dict[str, list[str]]]
"""Target ids by the id of the component whose relation rows name them, then by relation name."""


class Collection(il.Collection):
    """The components of one organisation, named from rows and built only when loaded.

    The organisation is read in two statements, each once per collection:
    the component rows, then the relation rows. A member is the instance
    when this collection holds it built, else a `ComponentRef`. A key the
    catalog no longer resolves is never a member, though ``get`` still
    answers its ref. A collection is a snapshot: a caller that needs the
    rows as they are later takes a new one.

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
        self._refs: dict[str, il.ComponentRef] = {}
        self._outlines: list[ComponentOutline] | None = None
        self._outlines_by_id: dict[str, ComponentOutline] = {}
        self._relations: tuple[list[Edge], BoundIds] | None = None

    # -- Reading ---------------------------------------------------------------

    def outlines(self) -> list[ComponentOutline]:
        """Outline every component of the organisation, reading no payload.

        Returns:
            One outline per component row, in no particular order; read once,
            by the organisation's first statement.
        """
        if self._outlines is None:
            self._outlines = ComponentOutline.read_organisation(self._engine, self._org_id, self._catalog)
            self._outlines_by_id = {str(outline.id): outline for outline in self._outlines}
        return self._outlines

    def get(self, component_id: str) -> il.Component | il.ComponentRef | None:
        """Look one component up without building it.

        Args:
            component_id: The component's id, in any spelling of its UUID.

        Returns:
            The instance when held, else a ref: from the organisation when it
            is read, else from one single-row read. ``None`` for an id absent,
            of another organisation, or that is no UUID.
        """
        component_id = self._canonical(component_id)
        held = self._held.get(component_id)
        if held is not None:
            return held
        ref = self._refs.get(component_id)
        if ref is not None:
            return ref
        if self._outlines is not None:
            outline = self._outlines_by_id.get(component_id)
            return self._ref(outline) if outline else None
        try:
            row_id = UUID(component_id)
        except ValueError:
            return None
        outlines = ComponentOutline.read_organisation(self._engine, self._org_id, self._catalog, component_id=row_id)
        return self._ref(outlines[0]) if outlines else None

    def __iter__(self) -> Iterator[il.Component | il.ComponentRef]:
        """Iterate the members.

        Yields:
            Each component whose key the catalog resolves: the instance when
            held, else its ref.
        """
        for outline in self.outlines():
            if outline.status is ComponentStatus.OK:
                component_id = str(outline.id)
                yield self._held.get(component_id) or self._ref(outline)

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

    def _read_units(self, component_ids: list[str]) -> tuple[list[Component], BoundIds]:
        """Read the units of some ids, their relation rows and their targets' outlines, in one statement.

        Each target's ref joins this collection, so `get` answers it during
        the build without a statement.

        Args:
            component_ids: The ids whose units to read; one that is no UUID
                names no row.

        Returns:
            The rows of the units (each unit's own row and its children), in
            creation order, and the targets of their relation rows, each
            relation's in id order.
        """
        row_ids = []
        for component_id in component_ids:
            try:
                row_ids.append(UUID(component_id))
            except ValueError:
                continue
        units = sa_select(func.coalesce(col(Component.parent_id), col(Component.id))).where(
            col(Component.org_id) == self._org_id, col(Component.id).in_(row_ids)
        )
        target, target_parent = aliased(Component), aliased(Component)
        statement = (
            select(Component, col(ComponentRelation.relation), *ComponentOutline.columns(target, target_parent))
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
        for row, relation, *outline in result:
            rows.setdefault(row.id, row)
            if relation is not None:
                bound.setdefault(str(row.id), {}).setdefault(relation, []).append(str(outline[0]))
                targets.setdefault(outline[0], outline)
        for target_outline in ComponentOutline.from_rows(targets.values(), self._catalog):
            self._ref(target_outline)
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
                    col(ComponentRelation.org_id),
                    col(ComponentRelation.from_kind),
                    col(ComponentRelation.to_kind),
                )
                .where(col(ComponentRelation.org_id) == self._org_id)
                .order_by(col(ComponentRelation.from_id), col(ComponentRelation.relation), col(ComponentRelation.to_id))
            )
            with session_scope(self._engine) as session:
                rows = [Edge._make(row) for row in session.connection().execute(statement).all()]
            bound: BoundIds = {}
            for row in rows:
                bound.setdefault(str(row.from_id), {}).setdefault(row.relation, []).append(str(row.to_id))
            self._relations = rows, bound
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
                        yield Edge(UUID(owner.id), name, UUID(match.id), self._org_id, "asset", "asset")

    def _ref(self, outline: ComponentOutline) -> il.ComponentRef:
        """The ref naming one outlined component, the same object on every call.

        Args:
            outline: The component's outline.

        Returns:
            The ref, carrying this collection.
        """
        component_id = str(outline.id)
        if component_id not in self._refs:
            self._refs[component_id] = il.ComponentRef(
                id=component_id,
                kind=outline.kind,
                key=outline.key,
                source_key=outline.source_key,
                parent_id=str(outline.parent_id) if outline.parent_id else None,
                enabled=outline.enabled,
                collection=self,
            )
        return self._refs[component_id]
