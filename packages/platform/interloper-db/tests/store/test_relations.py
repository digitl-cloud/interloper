"""Tests for the relation store's validated writes (``interloper_db.store.relations``)."""

from __future__ import annotations

from uuid import UUID, uuid4

import interloper as il
import pytest
from interloper.errors import ConfigError
from sqlalchemy import Engine
from sqlmodel import Session, select

from interloper_db import NotFoundError
from interloper_db.models import Component, ComponentRelation
from interloper_db.store import Edge, RelationQuery, Store

_ORG = uuid4()


def _relations(session: Session, from_id: UUID, name: str | None = None) -> list[ComponentRelation]:
    statement = select(ComponentRelation).where(ComponentRelation.from_id == from_id)
    if name:
        statement = statement.where(ComponentRelation.relation == name)
    return list(session.exec(statement).all())


def _child(source: Component, key: str) -> Component:
    return next(child for child in source.children if child.key == key)


class WireConnection(il.Connection):
    """Connection the wire sources bind."""


class GuardUpstream(il.Asset):
    """Upstream asset for the unbind-guard tests."""

    def data(self, context: il.ExecutionContext) -> list[dict]:
        return []


class GuardOther(il.Asset):
    """Asset no guard relation declares a key for."""

    def data(self, context: il.ExecutionContext) -> list[dict]:
        return []


class GuardRequired(il.Asset):
    """Asset with a required upstream on ``guard_upstream``."""

    up = il.Relation("asset", "guard_upstream")

    def data(self, context: il.ExecutionContext, up: il.Upstream) -> list[dict]:
        return []


class GuardOptional(il.Asset):
    """Asset with an optional upstream on ``guard_upstream``."""

    up = il.Relation("asset", "guard_upstream", optional=True)

    def data(self, context: il.ExecutionContext, up: il.Upstream | None) -> list[dict]:
        return []


class Matcher(il.Asset):
    """Asset fanning in the ``campaigns`` asset of every source."""

    campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True)

    def data(self, context: il.ExecutionContext) -> list[dict]:
        return []


class WireUpSource(il.Source):
    """Upstream source whose ``totals`` reads its sibling ``rows``."""

    class Rows(il.Asset):
        """Root asset of the source."""

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []

    class Totals(il.Asset):
        """Asset reading the source's own ``rows``."""

        rows = il.Relation("asset", "rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:
            return []


class WireOtherSource(il.Source):
    """Another source declaring a ``rows`` asset, of a different source key."""

    class Rows(il.Asset):
        """Homonym of ``WireUpSource.Rows``, owned by another source."""

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


class WireDownSource(il.Source):
    """Downstream source: a bound connection and a cross-source upstream."""

    connection: WireConnection

    class Consumer(il.Asset):
        """Asset reading ``wire_up_source.rows``."""

        rows = il.Relation("asset", "wire_up_source.rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:
            return []


class FirstCampaignSource(il.Source):
    """Source declaring a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaign entities of the first provider."""

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


class SecondCampaignSource(il.Source):
    """Another source declaring a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaign entities of the second provider."""

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


class SelfCampaignSource(il.Source):
    """Source whose ``campaigns`` asset fans in every source's ``campaigns``, its own included."""

    class Campaigns(il.Asset):
        """Asset whose wildcard relation matches its own identity."""

        peers: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


class InstanceSource(il.Source):
    """Discriminated source, so two of its instances coexist in one organisation."""

    account_id: str = il.InputField(default="", discriminator=True)

    class Rows(il.Asset):
        """Root asset of the instance."""

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []

    class Totals(il.Asset):
        """Asset reading its own instance's ``rows``."""

        rows = il.Relation("asset", "rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:
            return []


class ConsumerSource(il.Source):
    """Source reading another source's ``rows`` by qualified key and by wildcard."""

    class Qualified(il.Asset):
        """Asset pinned to ``instance_source.rows``, whichever instance it comes from."""

        rows: list[il.Asset] = il.Relation("asset", "instance_source.rows", many=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []

    class Wild(il.Asset):
        """Asset fanning in the ``rows`` asset of any source."""

        rows: list[il.Asset] = il.Relation("asset", "*.rows", many=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


@pytest.fixture
def store(component_db: Engine) -> Store:
    """A store whose catalog carries every class the relation tests declare.

    Returns:
        A store reading and writing the fixture database.
    """
    catalog = il.Catalog.from_assets(
        [
            GuardUpstream,
            GuardOther,
            GuardRequired,
            GuardOptional,
            Matcher,
            WireUpSource,
            WireOtherSource,
            WireDownSource,
            FirstCampaignSource,
            SecondCampaignSource,
            SelfCampaignSource,
            InstanceSource,
            ConsumerSource,
        ]
    )
    return Store(catalog=catalog)


@pytest.fixture
def connection(store: Store) -> Component:
    """A plaintext connection row the wire sources accept.

    Returns:
        The created connection component.
    """
    return store.components.create(_ORG, kind="connection", key="wire_connection", config={}, encrypted=False)


class TestRelationQuery:
    """Which edges a listing keeps."""

    def test_keeps_compares_destinations_by_their_text(self):
        a, target = uuid4(), uuid4()
        query = RelationQuery(to_id=[target])

        assert query.keeps(Edge(str(a), "r", str(target), "asset", "asset"))
        assert not query.keeps(Edge(str(a), "r", str(uuid4()), "asset", "asset"))


class TestAdd:
    """``add`` binds by name, through the declared relation's acceptance rule."""

    def test_single_valued_relation_repoints(self, store: Store, connection: Component, component_db: Engine):
        other = store.components.create(_ORG, kind="connection", key="wire_connection", config={}, encrypted=False)
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )

        store.relations.add(source.id, relation="connection", to_id=other.id)

        with Session(component_db) as session:
            assert [r.to_id for r in _relations(session, source.id, "connection")] == [other.id]

    def test_edge_from_row_holds_str_ids(self, store: Store, connection: Component):
        other = store.components.create(_ORG, kind="connection", key="wire_connection", config={}, encrypted=False)
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )

        row = store.relations.add(source.id, relation="connection", to_id=other.id)

        assert Edge.from_row(row) == Edge(str(source.id), "connection", str(other.id), "source", "connection")

    def test_many_valued_relation_accumulates(self, store: Store, component_db: Engine):
        first = store.components.create(_ORG, kind="source", key="first_campaign_source")
        second = store.components.create(_ORG, kind="source", key="second_campaign_source")
        matcher = store.components.create(
            _ORG, kind="asset", key="matcher", relations={"campaigns": [_child(first, "campaigns").id]}
        )

        store.relations.add(matcher.id, relation="campaigns", to_id=_child(second, "campaigns").id)

        with Session(component_db) as session:
            assert len(_relations(session, matcher.id, "campaigns")) == 2

    def test_wildcard_key_refuses_a_parentless_asset(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="first_campaign_source")
        matcher = store.components.create(
            _ORG, kind="asset", key="matcher", relations={"campaigns": [_child(first, "campaigns").id]}
        )
        standalone = store.components.create(_ORG, kind="asset", key="campaigns")

        with pytest.raises(ConfigError, match="does not accept"):
            store.relations.add(matcher.id, relation="campaigns", to_id=standalone.id)

    def test_rejects_a_kind_the_relation_does_not_declare(self, store: Store, connection: Component):
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )
        destination = store.components.create(_ORG, kind="destination", key="dest")

        with pytest.raises(ConfigError, match="does not accept"):
            store.relations.add(source.id, relation="connection", to_id=destination.id)

    def test_rejects_an_undeclared_name(self, store: Store, connection: Component):
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )

        with pytest.raises(ConfigError, match="declares no relation 'nope'"):
            store.relations.add(source.id, relation="nope", to_id=connection.id)

    def test_rejects_an_undeclared_key(self, store: Store):
        declared = store.components.create(_ORG, kind="asset", key="guard_upstream")
        required = store.components.create(_ORG, kind="asset", key="guard_required", relations={"up": [declared.id]})
        undeclared = store.components.create(_ORG, kind="asset", key="guard_other")

        with pytest.raises(ConfigError, match="does not accept"):
            store.relations.add(required.id, relation="up", to_id=undeclared.id)

    def test_checks_a_declared_key_against_the_parent_source(self, store: Store, connection: Component):
        wire_up = store.components.create(_ORG, kind="source", key="wire_up_source")
        other = store.components.create(_ORG, kind="source", key="wire_other_source")
        down = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )
        consumer = _child(down, "consumer")

        with pytest.raises(ConfigError, match="does not accept"):
            store.relations.add(consumer.id, relation="rows", to_id=_child(other, "rows").id)

        relation = store.relations.add(consumer.id, relation="rows", to_id=_child(wire_up, "rows").id)
        assert relation.to_id == _child(wire_up, "rows").id

    def test_identical_add_returns_the_existing_row(self, store: Store, connection: Component):
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )

        first = store.relations.add(source.id, relation="connection", to_id=connection.id)
        second = store.relations.add(source.id, relation="connection", to_id=connection.id)

        assert (second.from_id, second.relation, second.to_id) == (first.from_id, first.relation, first.to_id)
        assert len(store.collection(_ORG).edges(RelationQuery(relation="connection")).items) == 1

    def test_stamps_the_denormalized_org_and_kinds(self, store: Store, connection: Component):
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )

        relation = store.relations.add(source.id, relation="connection", to_id=connection.id)

        assert (relation.org_id, relation.from_kind, relation.to_kind) == (_ORG, "source", "connection")

    def test_a_missing_source_raises(self, store: Store, connection: Component):
        missing = uuid4()

        with pytest.raises(NotFoundError, match=f"Component {missing} not found"):
            store.relations.add(missing, relation="connection", to_id=connection.id)

    def test_a_cross_org_target_raises(self, store: Store, connection: Component):
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )
        foreign = store.components.create(uuid4(), kind="connection", key="wire_connection", config={}, encrypted=False)

        with pytest.raises(NotFoundError, match=f"Component {foreign.id} not found"):
            store.relations.add(source.id, relation="connection", to_id=foreign.id)


class TestRemove:
    """``remove`` refuses to empty a non-optional relation."""

    def test_unbinding_the_last_row_returns_the_relation_to_automatic(self, store: Store, component_db: Engine):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        required = store.components.create(_ORG, kind="asset", key="guard_required", relations={"up": [upstream.id]})

        store.relations.delete(required.id, relation="up", to_id=upstream.id)

        with Session(component_db) as session:
            assert _relations(session, required.id) == []
        (edge,) = store.collection(_ORG).edges(RelationQuery(relation="up")).items
        assert (edge.from_id, edge.to_id) == (str(required.id), str(upstream.id))

    def test_last_row_of_an_optional_relation_detaches(self, store: Store, component_db: Engine):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        optional = store.components.create(_ORG, kind="asset", key="guard_optional", relations={"up": [upstream.id]})

        store.relations.delete(optional.id, relation="up", to_id=upstream.id)

        with Session(component_db) as session:
            assert _relations(session, optional.id) == []

    def test_an_absent_row_is_a_no_op(self, store: Store, component_db: Engine):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        optional = store.components.create(_ORG, kind="asset", key="guard_optional")

        store.relations.delete(optional.id, relation="up", to_id=upstream.id)

        with Session(component_db) as session:
            assert _relations(session, optional.id) == []

    def test_delete_returns_the_removed_row(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        optional = store.components.create(_ORG, kind="asset", key="guard_optional", relations={"up": [upstream.id]})

        removed = store.relations.delete(optional.id, relation="up", to_id=upstream.id)

        assert removed is not None
        assert Edge.from_row(removed) == Edge(str(optional.id), "up", str(upstream.id), "asset", "asset")

    def test_deleting_an_absent_row_returns_none(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        optional = store.components.create(_ORG, kind="asset", key="guard_optional")

        assert store.relations.delete(optional.id, relation="up", to_id=upstream.id) is None


class TestSyncRelations:
    """``sync`` replaces each listed name wholesale."""

    def test_replaces_a_many_valued_relation_wholesale(self, store: Store, component_db: Engine):
        first = store.components.create(_ORG, kind="source", key="first_campaign_source")
        second = store.components.create(_ORG, kind="source", key="second_campaign_source")
        matcher = store.components.create(
            _ORG,
            kind="asset",
            key="matcher",
            relations={"campaigns": [_child(first, "campaigns").id, _child(second, "campaigns").id]},
        )

        store.components.update(matcher.id, relations={"campaigns": [_child(second, "campaigns").id]})

        with Session(component_db) as session:
            assert [r.to_id for r in _relations(session, matcher.id, "campaigns")] == [_child(second, "campaigns").id]

    def test_leaves_the_names_it_is_not_given_alone(self, store: Store, connection: Component, component_db: Engine):
        destination = store.components.create(_ORG, kind="destination", key="dest")
        source = store.components.create(
            _ORG,
            kind="source",
            key="wire_down_source",
            relations={"connection": [connection.id], "destinations": [destination.id]},
        )

        store.components.update(source.id, relations={"destinations": []})

        with Session(component_db) as session:
            assert len(_relations(session, source.id, "connection")) == 1
            assert _relations(session, source.id, "destinations") == []

    def test_refuses_to_empty_a_non_optional_relation(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        required = store.components.create(_ORG, kind="asset", key="guard_required", relations={"up": [upstream.id]})

        with pytest.raises(ConfigError, match="non-optional"):
            store.components.update(required.id, relations={"up": []})

    def test_repointing_a_non_optional_relation_is_allowed(self, store: Store):
        first = store.components.create(_ORG, kind="asset", key="guard_upstream")
        second = store.components.create(_ORG, kind="asset", key="guard_upstream")
        required = store.components.create(_ORG, kind="asset", key="guard_required", relations={"up": [first.id]})

        store.components.update(required.id, relations={"up": [second.id]})

        (row,) = store.collection(_ORG).edges(RelationQuery(relation="up")).items
        assert row.to_id == str(second.id)

    def test_rejects_an_undeclared_name(self, store: Store, connection: Component):
        with pytest.raises(ConfigError, match="declares no relation 'nope'"):
            store.components.create(_ORG, kind="source", key="wire_down_source", relations={"nope": [connection.id]})

    def test_rejects_several_targets_on_a_single_valued_relation(self, store: Store, connection: Component):
        other = store.components.create(_ORG, kind="connection", key="wire_connection", config={}, encrypted=False)

        with pytest.raises(ConfigError, match="single-valued"):
            store.components.create(
                _ORG,
                kind="source",
                key="wire_down_source",
                relations={"connection": [connection.id, other.id]},
            )


class TestSelfEdge:
    """No component fills its own relation, whatever the declared keys match."""

    def test_add_refuses_the_component_itself(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="self_campaign_source")
        campaigns = _child(source, "campaigns")

        with pytest.raises(ConfigError, match="cannot point at the component itself"):
            store.relations.add(campaigns.id, relation="peers", to_id=campaigns.id)

    def test_a_replacement_refuses_the_component_itself(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="self_campaign_source")
        campaigns = _child(source, "campaigns")

        with pytest.raises(ConfigError, match="cannot point at the component itself"):
            store.components.update(campaigns.id, relations={"peers": [campaigns.id]})


class TestSiblingInstanceScope:
    """A relation declaring only bare keys stays inside the owner's own source instance."""

    def test_refuses_another_instances_asset(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        second = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})

        with pytest.raises(ConfigError, match="belongs to another source instance"):
            store.relations.add(_child(first, "totals").id, relation="rows", to_id=_child(second, "rows").id)

    def test_a_qualified_key_accepts_either_instance(self, store: Store, component_db: Engine):
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        second = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        qualified = _child(store.components.create(_ORG, kind="source", key="consumer_source"), "qualified")

        store.relations.add(qualified.id, relation="rows", to_id=_child(first, "rows").id)
        store.relations.add(qualified.id, relation="rows", to_id=_child(second, "rows").id)

        with Session(component_db) as session:
            assert {row.to_id for row in _relations(session, qualified.id, "rows")} == {
                _child(first, "rows").id,
                _child(second, "rows").id,
            }

    def test_a_wildcard_key_accepts_either_instance(self, store: Store, component_db: Engine):
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        second = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        wild = _child(store.components.create(_ORG, kind="source", key="consumer_source"), "wild")

        store.relations.add(wild.id, relation="rows", to_id=_child(first, "rows").id)
        store.relations.add(wild.id, relation="rows", to_id=_child(second, "rows").id)

        with Session(component_db) as session:
            assert {row.to_id for row in _relations(session, wild.id, "rows")} == {
                _child(first, "rows").id,
                _child(second, "rows").id,
            }


class TestCheckBound:
    """``check_bound`` asks a binding of every required relation but an automatic one."""

    def test_an_unbound_automatic_relation_is_accepted(self, store: Store):
        store.components.create(_ORG, kind="asset", key="matcher")
