"""The platform collection names an organisation's components from rows and builds a unit only when loaded."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import interloper as il
import pytest
from cryptography.fernet import InvalidToken
from interloper.errors import ConfigError, DAGError
from pydantic import model_validator
from sqlalchemy import Engine, event
from sqlmodel import Session, select

from interloper_db import ComponentLoadError, DecryptionError, NotFoundError
from interloper_db.models import Component, ComponentRelation
from interloper_db.store import Collection, ComponentRef, RelationQuery, Store
from interloper_db.store.components import ComponentStatus

_DAILY = il.TimePartitionConfig(column="date", allow_window=False)


class CampaignsA(il.Source):
    """First provider of a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaigns."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            """Never materialized by these tests.

            Args:
                context: The execution context of the materialization.

            Returns:
                No rows.
            """
            return []


class CampaignsB(il.Source):
    """Second provider of a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaigns."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            """Never materialized by these tests.

            Args:
                context: The execution context of the materialization.

            Returns:
                No rows.
            """
            return []


class Rollup(il.Source):
    """Source whose ``totals`` reads every source's ``campaigns``."""

    class Totals(il.Asset):
        """Totals over campaigns."""

        campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True, optional=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            """Never materialized by these tests.

            Args:
                context: The execution context of the materialization.

            Returns:
                No rows.
            """
            return []


class DemoSource(il.Source):
    """A daily source whose assets form the ``a -> b,c,d -> e`` DAG."""

    hello: str = il.InputField(default="world")

    @il.asset(partitioning=_DAILY)
    def a(self) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def b(self, a: il.Upstream) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def c(self, a: il.Upstream) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def d(self, a: il.Upstream) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def e(self, b: il.Upstream, c: il.Upstream, d: il.Upstream) -> list[dict]:
        return []


class NarrowedDemoSource(il.Source):
    """``demo_source`` as a later release declares it: ``a`` alone."""

    key = "demo_source"

    @il.asset(partitioning=_DAILY)
    def a(self) -> list[dict]:
        return []


@il.asset(partitioning=_DAILY)
def demo_asset() -> list[dict]:
    return []


class ShopConnection(il.Connection):
    """Connection the shop source binds."""


class SealedConnection(il.Connection):
    """Connection whose stored payload a later release may refuse."""

    port: int = 0
    api_key: str = il.SecretField()


class FaultyShopConnection(il.Connection):
    """``shop_connection`` as a release with a bug in its class builds it."""

    key = "shop_connection"

    @model_validator(mode="before")
    @classmethod
    def _fail(cls, data: Any) -> Any:
        raise RuntimeError("a bug in the class")


class Warehouse(il.MemoryDestination):
    """Destination the test sources write to."""


class Shop(il.Source):
    """Upstream source: a bound connection and one asset other sources read."""

    connection: ShopConnection

    class Orders(il.Asset):
        """The asset the finance source reads by qualified key."""

        back = il.Relation("asset", "finance.revenue", optional=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            """Never materialized by these tests.

            Args:
                context: The execution context of the materialization.

            Returns:
                No rows.
            """
            return []


class Finance(il.Source):
    """Downstream source whose assets both read ``shop.orders``."""

    class Revenue(il.Asset):
        """Asset with a cross-source upstream."""

        orders = il.Relation("asset", "shop.orders")

        def data(self, context: il.ExecutionContext, orders: il.Upstream) -> list[dict]:  # pragma: no cover
            """Never materialized by these tests.

            Args:
                context: The execution context of the materialization.
                orders: The upstream read from ``shop.orders``.

            Returns:
                No rows.
            """
            return []

    class Cogs(il.Asset):
        """A second asset reading the same cross-source upstream as ``Revenue``."""

        orders = il.Relation("asset", "shop.orders")

        def data(self, context: il.ExecutionContext, orders: il.Upstream) -> list[dict]:  # pragma: no cover
            """Never materialized by these tests.

            Args:
                context: The execution context of the materialization.
                orders: The upstream read from ``shop.orders``.

            Returns:
                No rows.
            """
            return []


class FakeChain(il.Component):
    """Test-only kind whose vocabulary no store code knows."""

    links: list[il.Component] = il.Relation(["source", "fake_chain"], many=True, optional=True)


il.KINDS.register(FakeChain.kind, FakeChain.anchor())


class WireConnection(il.Connection):
    """Connection the wire sources bind."""


class GuardUpstream(il.Asset):
    """Parentless asset the guard relations read."""

    def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
        return []


class GuardRequired(il.Asset):
    """Asset with a required upstream on ``guard_upstream``."""

    up = il.Relation("asset", "guard_upstream")

    def data(self, context: il.ExecutionContext, up: il.Upstream) -> list[dict]:  # pragma: no cover
        return []


class GuardOptional(il.Asset):
    """Asset with an optional upstream on ``guard_upstream``."""

    up = il.Relation("asset", "guard_upstream", optional=True)

    def data(self, context: il.ExecutionContext, up: il.Upstream | None) -> list[dict]:  # pragma: no cover
        return []


class Matcher(il.Asset):
    """Parentless asset fanning in the ``campaigns`` asset of every source."""

    campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True)

    def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
        return []


class MixedReach(il.Asset):
    """Parentless asset whose one relation names a parentless asset and another source's asset."""

    up: list[il.Asset] = il.Relation("asset", ["guard_upstream", "instance_source.rows"], many=True)

    def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
        return []


class SingleReader(il.Asset):
    """Parentless asset reading one ``instance_source.rows`` through a single-valued relation."""

    rows = il.Relation("asset", "instance_source.rows")

    def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:  # pragma: no cover
        return []


class WireUpSource(il.Source):
    """Source whose ``totals`` reads its sibling ``rows``."""

    class Rows(il.Asset):
        """Root asset of the source."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Asset reading the source's own ``rows``."""

        rows = il.Relation("asset", "rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:  # pragma: no cover
            return []


class WireDownSource(il.Source):
    """Downstream source: a bound connection and a cross-source upstream."""

    connection: WireConnection

    class Consumer(il.Asset):
        """Asset reading ``wire_up_source.rows``."""

        rows = il.Relation("asset", "wire_up_source.rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:  # pragma: no cover
            return []


class TwoKeySource(il.Source):
    """Source naming two of its own assets on one single-valued relation."""

    class First(il.Asset):
        """One of the two candidate siblings."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Second(il.Asset):
        """The other candidate sibling."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Asset declaring both sibling keys under one single-valued name."""

        rows = il.Relation("asset", ["first", "second"])

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:  # pragma: no cover
            return []


class SelfKeySource(il.Source):
    """Source whose only asset declares a bare key naming its own key."""

    class Rows(il.Asset):
        """Asset whose ``peers`` relation names ``rows``, which is its own key."""

        peers: list[il.Asset] = il.Relation("asset", "rows", many=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class MixedKeySource(il.Source):
    """Source mixing a bare sibling key and a qualified cross-source one on one relation."""

    class Rows(il.Asset):
        """The sibling the bare key names."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Asset naming its own source's ``rows`` and another source's."""

        rows: list[il.Asset] = il.Relation("asset", ["rows", "wire_up_source.rows"], many=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class InstanceSource(il.Source):
    """Discriminated source, so two of its instances coexist in one organisation."""

    account_id: str = il.InputField(default="", discriminator=True)

    class Rows(il.Asset):
        """Root asset of the instance."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Asset reading its own instance's ``rows``."""

        rows = il.Relation("asset", "rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:  # pragma: no cover
            return []


class QualifiedSiblingSource(il.Source):
    """Discriminated source whose ``totals`` names its sibling ``rows`` by qualified key."""

    account_id: str = il.InputField(default="", discriminator=True)

    class Rows(il.Asset):
        """The sibling the qualified key names."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Asset reading ``qualified_sibling_source.rows``, which its source wires to its own sibling."""

        rows = il.Relation("asset", "qualified_sibling_source.rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:  # pragma: no cover
            return []


class ConsumerSource(il.Source):
    """Source reading another source's ``rows`` by qualified key and by wildcard."""

    class Qualified(il.Asset):
        """Asset pinned to ``instance_source.rows``, whichever instance it comes from."""

        rows: list[il.Asset] = il.Relation("asset", "instance_source.rows", many=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Wild(il.Asset):
        """Asset fanning in the ``rows`` asset of any source."""

        rows: list[il.Asset] = il.Relation("asset", "*.rows", many=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class FirstCampaignSource(il.Source):
    """Source declaring a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaign entities of the first provider."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class SecondCampaignSource(il.Source):
    """Another source declaring a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaign entities of the second provider."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class UpstreamShop(il.Source):
    """Source whose ``orders`` the rollup reads by qualified key."""

    class Orders(il.Asset):
        """Orders."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class UpstreamRollup(il.Source):
    """Source whose ``totals`` reads every source's ``campaigns``, the shop's ``orders`` and its sibling."""

    class Base(il.Asset):
        """The sibling ``totals`` reads."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Totals over campaigns, orders and the sibling."""

        campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True, optional=True)
        orders: il.Asset | None = il.Relation("asset", "upstream_shop.orders", optional=True)
        base: il.Asset | None = il.Relation("asset", "base", optional=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class WildSiblingSource(il.Source):
    """Source whose ``totals`` fans in every source's ``campaigns``, its own sibling's included."""

    class Campaigns(il.Asset):
        """The sibling the wildcard also matches."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Totals over every ``campaigns`` asset."""

        campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True, optional=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


_CATALOG = il.Catalog.from_assets(
    [
        CampaignsA,
        CampaignsB,
        Rollup,
        DemoSource,
        demo_asset,
        ShopConnection,
        SealedConnection,
        Warehouse,
        Shop,
        Finance,
        FakeChain,
        WireConnection,
        GuardUpstream,
        GuardRequired,
        GuardOptional,
        Matcher,
        MixedReach,
        SingleReader,
        WireUpSource,
        WireDownSource,
        TwoKeySource,
        SelfKeySource,
        MixedKeySource,
        InstanceSource,
        QualifiedSiblingSource,
        ConsumerSource,
        FirstCampaignSource,
        SecondCampaignSource,
        UpstreamShop,
        UpstreamRollup,
        WildSiblingSource,
    ]
)
_ORG = uuid4()


@pytest.fixture
def store(component_db: Engine) -> Store:
    """A store over the in-memory database with the tests' catalog.

    Returns:
        A store reading and writing the fixture database.
    """
    return Store(catalog=_CATALOG)


@pytest.fixture
def rollup_org(store: Store) -> SimpleNamespace:
    """An organisation with two providers and a rollup, each source with its assets.

    Returns:
        The source rows by name.
    """
    return SimpleNamespace(
        provider_a=store.components.create(_ORG, kind="source", key="campaigns_a"),
        provider_b=store.components.create(_ORG, kind="source", key="campaigns_b"),
        rollup=store.components.create(_ORG, kind="source", key="rollup"),
    )


@contextmanager
def _statements(engine: Engine) -> Generator[list[str]]:
    sent: list[str] = []

    def record(_connection, _cursor, statement, *_) -> None:
        sent.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        yield sent
    finally:
        event.remove(engine, "before_cursor_execute", record)


def _child(source: Component, key: str) -> Component:
    """Pick one child row of a source row by asset key.

    Args:
        source: The source row whose children are searched.
        key: The child asset's key.

    Returns:
        The matching child row.
    """
    return next(child for child in source.children if child.key == key)


def _asset(source: il.Component, key: str) -> il.Asset:
    """Pick one asset of a built source by key.

    Args:
        source: The built source.
        key: The asset's key.

    Returns:
        The matching asset instance.
    """
    assert isinstance(source, il.Source)
    return next(asset for asset in source.assets if asset.key == key)


def _load(store: Store, component: Component) -> il.Component:
    """Load one component on a fresh collection of the tests' organisation.

    Args:
        store: The store the collection is taken from.
        component: The component's row.

    Returns:
        The built component.
    """
    [loaded] = store.collection(_ORG).load(str(component.id))
    return loaded


@pytest.fixture
def shop_connection(store: Store) -> Component:
    """The connection row a ``shop`` source must bind.

    Returns:
        The created connection component, stored in plaintext.
    """
    return store.components.create(_ORG, kind="connection", key="shop_connection", config={}, encrypted=False)


class TestRefs:
    """The organisation is read once per collection, every row as its ref."""

    def test_refs_read_the_organisation_in_one_statement(
        self, store: Store, rollup_org: SimpleNamespace, component_db: Engine
    ):
        collection = store.collection(_ORG)

        with _statements(component_db) as sent:
            refs = collection.refs()

        assert len(sent) == 1
        assert {ref.key for ref in refs} == {"campaigns_a", "campaigns_b", "rollup", "campaigns", "totals"}

    def test_the_organisation_is_read_once_per_collection(
        self, store: Store, rollup_org: SimpleNamespace, component_db: Engine
    ):
        collection = store.collection(_ORG)

        with _statements(component_db) as first:
            members = list(collection)
            collection.bound_ids(str(rollup_org.rollup.id), il.UPSTREAM)
            collection.refs()
        with _statements(component_db) as second:
            list(collection)
            collection.bound_ids(str(rollup_org.rollup.id), il.UPSTREAM)
            collection.refs()

        assert len(first) == 2
        assert second == []
        assert len(members) == 6

    def test_refs_list_every_row_whatever_its_status(self, store: Store, rollup_org: SimpleNamespace):
        collection = Store(catalog=il.Catalog.from_assets([CampaignsA, Rollup])).collection(_ORG)

        refs = {ref.id: ref for ref in collection.refs()}
        members = {member.id for member in collection}

        drifted = str(rollup_org.provider_b.id)
        assert len(refs) == 6
        assert refs[drifted].status is not ComponentStatus.OK
        assert drifted not in members
        assert members < set(refs)

    def test_a_target_read_by_a_load_is_the_ref_refs_and_get_answer_after(
        self, store: Store, shop_connection: Component, component_db: Engine
    ):
        warehouse = store.components.create(_ORG, kind="destination", key="warehouse")
        shop = store.components.create(
            _ORG,
            kind="source",
            key="shop",
            relations={"connection": [shop_connection.id], "destinations": [warehouse.id]},
        )
        collection = store.collection(_ORG)
        collection.load(str(shop.id))

        with _statements(component_db) as sent:
            target = collection.get(str(warehouse.id))
        listed = next(ref for ref in collection.refs() if ref.id == str(warehouse.id))

        assert isinstance(target, ComponentRef)
        assert sent == []
        assert listed is target
        assert collection.get(str(warehouse.id)) is target

    def test_refs_of_ids_read_those_rows_alone_in_one_statement_in_the_order_given(
        self, store: Store, rollup_org: SimpleNamespace, component_db: Engine
    ):
        rollup, provider_a = str(rollup_org.rollup.id), str(rollup_org.provider_a.id)
        collection = store.collection(_ORG)

        with _statements(component_db) as cold:
            refs = collection.refs([rollup, provider_a.upper()])
        with _statements(component_db) as again:
            repeated = collection.refs([rollup, provider_a])
        with _statements(component_db) as unread:
            collection.get(str(rollup_org.provider_b.id))

        assert [ref.id for ref in refs] == [rollup, provider_a]
        assert (len(cold), again, len(unread)) == (1, [], 1)
        assert repeated == refs
        assert all(first is second for first, second in zip(repeated, refs, strict=True))

    def test_refs_of_ids_leave_out_an_id_the_organisation_does_not_hold(
        self, store: Store, rollup_org: SimpleNamespace
    ):
        elsewhere = store.components.create(uuid4(), kind="source", key="campaigns_a")
        rollup = str(rollup_org.rollup.id)

        refs = store.collection(_ORG).refs([str(uuid4()), rollup, str(elsewhere.id), "not-a-uuid"])

        assert [ref.id for ref in refs] == [rollup]

    def test_refs_of_ids_send_no_statement_once_the_organisation_is_read(
        self, store: Store, rollup_org: SimpleNamespace, component_db: Engine
    ):
        rollup = str(rollup_org.rollup.id)
        collection = store.collection(_ORG)
        listed = next(ref for ref in collection.refs() if ref.id == rollup)

        with _statements(component_db) as sent:
            refs = collection.refs([str(uuid4()), rollup])

        assert sent == []
        assert len(refs) == 1
        assert refs[0] is listed

    def test_a_row_is_named_once_and_refs_answer_with_that_ref(
        self, store: Store, rollup_org: SimpleNamespace, component_db: Engine
    ):
        rollup, provider_a = rollup_org.rollup, rollup_org.provider_a
        collection = store.collection(_ORG)

        with _statements(component_db) as sent:
            first = collection.ref(rollup)
            again = collection.ref(rollup)
            other = collection.ref(provider_a)
            listed = collection.refs([str(rollup.id)])

        assert sent == []
        assert again is first
        assert first == ComponentRef.from_row(rollup, collection)
        assert other.id == str(provider_a.id)
        assert listed[0] is first

    def test_a_row_names_itself_as_the_ref_the_collection_already_read(self, store: Store, rollup_org: SimpleNamespace):
        collection = store.collection(_ORG)
        read = collection.refs([str(rollup_org.rollup.id)])[0]

        assert collection.ref(rollup_org.rollup) is read

    def test_the_store_takes_a_new_collection_every_time(self, store: Store):
        assert store.collection(_ORG) is not store.collection(_ORG)
        assert isinstance(store.collection(_ORG), Collection)


class TestGet:
    """A component is answered as a ref, without building it."""

    def test_get_answers_a_ref_without_building(self, store: Store, rollup_org: SimpleNamespace, component_db: Engine):
        totals = next(child for child in rollup_org.rollup.children if child.key == "totals")
        collection = store.collection(_ORG)

        with _statements(component_db) as cold:
            ref = collection.get(str(totals.id))
        with _statements(component_db) as again:
            collection.get(str(totals.id))
            list(collection)
            warm = collection.get(str(totals.id))

        assert isinstance(ref, ComponentRef)
        assert ref.identity == il.ComponentIdentity("rollup", "totals")
        assert ref.parent_id == str(rollup_org.rollup.id)
        assert ref.enabled is True
        assert (ref.status, ref.name) == (ComponentStatus.OK, None)
        assert ref.collection is collection
        assert len(cold) == 1
        assert len(again) == 1
        assert warm is ref

    def test_get_answers_a_warm_collection_with_no_statement(
        self, store: Store, rollup_org: SimpleNamespace, component_db: Engine
    ):
        collection = store.collection(_ORG)
        list(collection)

        with _statements(component_db) as sent:
            ref = collection.get(str(rollup_org.rollup.id))

        assert isinstance(ref, il.ComponentRef)
        assert ref.parent_id is None
        assert sent == []

    def test_get_answers_any_spelling_with_the_same_ref(self, store: Store, rollup_org: SimpleNamespace):
        collection = store.collection(_ORG)
        component_id = str(rollup_org.rollup.id)

        ref = collection.get(component_id.upper())

        assert ref is not None
        assert collection.get(component_id) is ref

    def test_an_unknown_id_is_none(self, store: Store, rollup_org: SimpleNamespace):
        assert store.collection(_ORG).get(str(uuid4())) is None
        assert store.collection(_ORG).get("not-a-uuid") is None


class TestOrganisation:
    """A collection answers its own organisation only."""

    def test_a_collection_answers_its_organisation_only(self, store: Store, rollup_org: SimpleNamespace):
        elsewhere = store.components.create(uuid4(), kind="source", key="campaigns_a")
        collection = store.collection(_ORG)

        assert collection.get(str(elsewhere.id)) is None
        assert str(elsewhere.id) not in {member.id for member in collection}
        assert collection.get(str(elsewhere.id)) is None

    def test_two_collections_never_share_an_instance(self, store: Store, rollup_org: SimpleNamespace):
        first, second = store.collection(_ORG), store.collection(_ORG)

        assert first.get(str(rollup_org.rollup.id)) is not second.get(str(rollup_org.rollup.id))


class TestIteration:
    """Which rows are members."""

    def test_iteration_skips_drifted_and_disabled_keys(self, store: Store, rollup_org: SimpleNamespace):
        drifted = Store(catalog=il.Catalog.from_assets([CampaignsA, Rollup]))
        collection = drifted.collection(_ORG)

        members = {member.id for member in collection}
        ref = collection.get(str(rollup_org.provider_b.id))

        assert str(rollup_org.provider_b.id) not in members
        assert str(rollup_org.provider_a.id) in members
        assert isinstance(ref, il.ComponentRef)
        assert ref.key == "campaigns_b"
        assert collection.assets_by_identity().keys().isdisjoint({il.ComponentIdentity("campaigns_b", "campaigns")})

    def test_get_answers_a_drifted_ref_once_the_organisation_is_read(self, store: Store, rollup_org: SimpleNamespace):
        collection = Store(catalog=il.Catalog.from_assets([CampaignsA, Rollup])).collection(_ORG)
        list(collection)

        assert isinstance(collection.get(str(rollup_org.provider_b.id)), il.ComponentRef)

    def test_a_disabled_asset_is_still_a_member(self, store: Store, rollup_org: SimpleNamespace):
        campaigns = next(child for child in rollup_org.provider_a.children if child.key == "campaigns")
        store.components.merge_config(campaigns.id, {"enabled": False})

        members = {member.id: member for member in store.collection(_ORG)}

        member = members[str(campaigns.id)]
        assert isinstance(member, il.ComponentRef)
        assert member.enabled is False

    def test_the_assets_are_grouped_by_identity(self, store: Store, rollup_org: SimpleNamespace):
        grouped = store.collection(_ORG).assets_by_identity()

        assert len(grouped[il.ComponentIdentity("campaigns_a", "campaigns")]) == 1
        assert il.ComponentIdentity("rollup", "totals") in grouped


class TestBoundIds:
    """Bindings come from the relation rows."""

    def test_bound_ids_reads_relation_rows(self, store: Store, rollup_org: SimpleNamespace):
        store.relations.add(rollup_org.rollup.id, relation=il.UPSTREAM, to_id=rollup_org.provider_a.id)
        collection = store.collection(_ORG)

        assert collection.bound_ids(str(rollup_org.rollup.id), il.UPSTREAM) == [str(rollup_org.provider_a.id)]
        assert collection.bound_ids(str(rollup_org.provider_a.id), il.UPSTREAM) == []

    def test_bound_ids_are_in_id_order(self, store: Store, rollup_org: SimpleNamespace):
        providers = sorted([rollup_org.provider_a.id, rollup_org.provider_b.id], reverse=True)
        for provider in providers:
            store.relations.add(rollup_org.rollup.id, relation=il.UPSTREAM, to_id=provider)

        bound = store.collection(_ORG).bound_ids(str(rollup_org.rollup.id), il.UPSTREAM)

        assert bound == [str(provider) for provider in sorted(providers)]

    def test_a_loaded_member_answers_from_its_rows(self, store: Store, rollup_org: SimpleNamespace):
        store.relations.add(rollup_org.rollup.id, relation=il.UPSTREAM, to_id=rollup_org.provider_a.id)
        collection = store.collection(_ORG)
        [rollup] = collection.load(str(rollup_org.rollup.id))
        provider_b = collection.get(str(rollup_org.provider_b.id))
        assert isinstance(provider_b, il.ComponentRef)

        rollup.bind(il.UPSTREAM, provider_b)

        assert rollup.bound_ids(il.UPSTREAM) == [str(rollup_org.provider_a.id), str(rollup_org.provider_b.id)]
        assert collection.bound_ids(str(rollup.id), il.UPSTREAM) == [str(rollup_org.provider_a.id)]


class TestLoad:
    """A load builds a unit from its rows in one statement, and nothing outside it."""

    def test_loading_a_source_is_one_statement(self, store: Store, shop_connection: Component, component_db: Engine):
        warehouse = store.components.create(_ORG, kind="destination", key="warehouse")
        finance = store.components.create(_ORG, kind="source", key="finance")
        shop = store.components.create(
            _ORG,
            kind="source",
            key="shop",
            relations={"connection": [shop_connection.id], "destinations": [warehouse.id]},
        )
        store.relations.add(shop.id, relation=il.UPSTREAM, to_id=finance.id)
        collection = store.collection(_ORG)

        with _statements(component_db) as sent:
            [source] = collection.load(str(shop.id))

        assert isinstance(source, Shop)
        assert len(sent) == 1
        assert [asset.key for asset in source.assets] == ["orders"]
        assert source.bound_ids(il.UPSTREAM) == [str(finance.id)]
        assert source.bound_ids("destinations") == [str(warehouse.id)]

    def test_loading_reads_no_other_unit(self, store: Store, shop_connection: Component, component_db: Engine):
        warehouse = store.components.create(_ORG, kind="destination", key="warehouse")
        shop = store.components.create(
            _ORG,
            kind="source",
            key="shop",
            relations={"connection": [shop_connection.id], "destinations": [warehouse.id]},
        )
        collection = store.collection(_ORG)
        [source] = collection.load(str(shop.id))
        assert isinstance(source, Shop)

        with _statements(component_db) as naming:
            bound = source.bound_ids("connection")
        with _statements(component_db) as first:
            connection = source.connection
        with _statements(component_db) as second:
            again = source.connection

        assert bound == [str(shop_connection.id)]
        assert naming == []
        assert isinstance(connection, ShopConnection)
        assert len(first) == 1
        assert again is connection
        assert second == []
        assert isinstance(collection.get(str(warehouse.id)), il.ComponentRef)

    def test_loading_a_source_decrypts_nothing_until_its_connection_is_read(self, component_db: Engine):
        decrypted: list[bytes] = []

        def decrypt(payload: bytes) -> bytes:
            decrypted.append(payload)
            return payload[::-1]

        store = Store(catalog=_CATALOG, encrypt=lambda payload: payload[::-1], decrypt=decrypt)
        connection = store.components.create(_ORG, kind="connection", key="shop_connection", config={})
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [connection.id]})
        assert connection.encrypted
        decrypted.clear()

        source = _load(store, shop)
        after_load = len(decrypted)
        assert isinstance(source, Shop)
        source.connection

        assert (after_load, len(decrypted)) == (0, 1)

    def test_loading_an_asset_then_its_source_builds_the_source_once(self, store: Store, component_db: Engine):
        demo = store.components.create(_ORG, kind="source", key="demo_source")
        collection = store.collection(_ORG)
        [asset] = collection.load(str(_child(demo, "a").id))

        with _statements(component_db) as sent:
            [source] = collection.load(str(demo.id))

        assert asset.parent is source
        assert sent == []

    def test_two_loads_of_one_id_are_one_instance_and_one_statement(self, store: Store, component_db: Engine):
        demo = store.components.create(_ORG, kind="source", key="demo_source")
        collection = store.collection(_ORG)

        with _statements(component_db) as sent:
            [first] = collection.load(str(demo.id))
            [second] = collection.load(str(demo.id))

        assert first is second
        assert len(sent) == 1

    def test_siblings_in_a_loaded_unit_are_built_instances(self, store: Store):
        demo = store.components.create(_ORG, kind="source", key="demo_source")
        for owner, name in (("b", "a"), ("e", "b")):
            store.relations.add(_child(demo, owner).id, relation=name, to_id=_child(demo, name).id)
        source = _load(store, demo)

        copy = source(hello="there")

        for built in (source, copy):
            assert _asset(built, "e").bound("b") is _asset(built, "b")
            assert _asset(built, "b").bound("a") is _asset(built, "a")

    def test_several_ids_load_in_argument_order(self, store: Store, component_db: Engine):
        demo = store.components.create(_ORG, kind="source", key="demo_source")
        standalone = store.components.create(_ORG, kind="asset", key="demo_asset")
        collection = store.collection(_ORG)

        with _statements(component_db) as sent:
            loaded = collection.load(str(standalone.id), str(_child(demo, "e").id), str(demo.id))

        assert [component.id for component in loaded] == [
            str(standalone.id),
            str(_child(demo, "e").id),
            str(demo.id),
        ]
        assert loaded[1].parent is loaded[2]
        assert len(sent) == 1

    def test_an_id_absent_from_the_organisation_is_not_found(self, store: Store):
        missing = uuid4()
        elsewhere = store.components.create(uuid4(), kind="source", key="demo_source")

        with pytest.raises(NotFoundError, match=f"Component {missing} not found"):
            store.collection(_ORG).load(str(missing))
        with pytest.raises(NotFoundError, match=f"Component {elsewhere.id} not found"):
            store.collection(_ORG).load(str(elsewhere.id))
        with pytest.raises(NotFoundError, match="Component not-a-uuid not found"):
            store.collection(_ORG).load("not-a-uuid")

    def test_an_id_in_another_spelling_answers_the_same_instance_warm_and_cold(self, store: Store):
        demo = store.components.create(_ORG, kind="source", key="demo_source")
        canonical, spelled = str(demo.id), str(demo.id).upper()
        cold, warm = store.collection(_ORG), store.collection(_ORG)
        list(warm)

        for collection in (cold, warm):
            assert collection.get(spelled) is collection.get(canonical)
            [source] = collection.load(spelled)
            assert collection.load(canonical) == [source]
            assert collection.get(spelled) is source

    def test_an_asset_stored_after_its_source_was_loaded_is_not_found(self, store: Store):
        demo = store.components.create(_ORG, kind="source", key="demo_source", children=["a"])
        collection = store.collection(_ORG)
        [source] = collection.load(str(demo.id))
        later = _child(store.components.update(demo.id, children=["a", "b"]), "b")

        with pytest.raises(NotFoundError, match=f"Component {later.id} not found"):
            collection.load(str(later.id))
        assert collection.load(str(demo.id))[0] is source
        assert store.collection(_ORG).load(str(later.id))[0].key == "b"

    def test_a_load_opens_one_span_naming_what_it_reads(self, store: Store, span_exporter):
        demo = store.components.create(_ORG, kind="source", key="demo_source")
        collection = store.collection(_ORG)

        collection.load(str(demo.id))
        collection.load(str(demo.id))

        spans = [span for span in span_exporter.get_finished_spans() if span.name == "interloper.store.load"]
        assert len(spans) == 1
        assert spans[0].attributes is not None
        assert spans[0].attributes["interloper.target.id"] == str(demo.id)

    def test_a_load_of_several_ids_names_none_of_them_on_its_span(self, store: Store, span_exporter):
        demo = store.components.create(_ORG, kind="source", key="demo_source")
        standalone = store.components.create(_ORG, kind="asset", key="demo_asset")

        store.collection(_ORG).load(str(demo.id), str(standalone.id))

        [span] = [span for span in span_exporter.get_finished_spans() if span.name == "interloper.store.load"]
        assert span.attributes is not None
        assert "interloper.target.id" not in span.attributes


class TestLoadFailures:
    """A stored component this deployment can no longer load fails the loads that build it, naming no value."""

    def test_a_key_the_catalog_no_longer_resolves_is_drift(self, component_db: Engine):
        writer = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = writer.components.create(_ORG, kind="source", key="demo_source")
        reader = Store(catalog=il.Catalog(components={}))

        with pytest.raises(
            ComponentLoadError,
            match=rf"Source 'demo_source' \({row.id}\) can no longer be loaded: CatalogKeyError",
        ):
            reader.collection(_ORG).load(str(row.id))

    def test_a_config_the_class_refuses_names_the_field_never_its_value(self, component_db: Engine):
        store = Store(catalog=_CATALOG, encrypt=lambda payload: payload[::-1], decrypt=lambda payload: payload[::-1])
        row = store.components.create(_ORG, kind="connection", key="sealed_connection", config={"port": "s3cret-value"})

        with pytest.raises(ComponentLoadError) as raised:
            store.collection(_ORG).load(str(row.id))

        message = str(raised.value)
        assert f"Connection 'sealed_connection' ({row.id}) can no longer be loaded" in message
        assert "port" in message
        assert "api_key" in message
        assert "s3cret-value" not in message

    def test_a_field_the_class_no_longer_declares_is_named_never_its_value(self, store: Store, component_db: Engine):
        demo = store.components.create(_ORG, kind="source", key="demo_source", config={"retired": "s3cret-value"})
        child = _child(store.components.create(_ORG, kind="source", key="demo_source"), "b")
        with Session(component_db) as session:
            stored = session.get(Component, child.id)
            assert stored is not None
            stored.config = {"retired": "s3cret-value"}
            session.add(stored)
            session.commit()

        for row, owner in ((demo, "DemoSource"), (child, "b")):
            with pytest.raises(ComponentLoadError) as raised:
                _load(store, row)

            message = str(raised.value)
            assert f"ConfigError: {owner} declares no field or relation 'retired'" in message
            assert "s3cret-value" not in message

    def test_an_asset_the_source_no_longer_declares_is_drift(self, component_db: Engine):
        writer = Store(catalog=il.Catalog.from_assets([DemoSource]))
        source = writer.components.create(_ORG, kind="source", key="demo_source", children=["a", "b"])
        with Session(component_db) as session:
            orphan = Component(org_id=_ORG, kind="asset", key="never_declared", parent_id=source.id)
            session.add(orphan)
            session.commit()
            orphan_id = orphan.id
        narrowed = Store(catalog=il.Catalog.from_assets([NarrowedDemoSource]))

        for reader, component_id in ((writer, orphan_id), (narrowed, source.id), (narrowed, _child(source, "b").id)):
            with pytest.raises(ComponentLoadError, match=rf"Source 'demo_source' \({source.id}\).* declares no asset"):
                reader.collection(_ORG).load(str(component_id))

    def test_a_payload_that_no_longer_decrypts_is_a_decryption_error(self, component_db: Engine):
        writer = Store(catalog=_CATALOG, encrypt=lambda payload: payload, decrypt=lambda payload: payload)
        row = writer.components.create(_ORG, kind="connection", key="shop_connection", config={})

        def broken_decrypt(payload: bytes) -> bytes:
            raise InvalidToken

        reader = Store(catalog=_CATALOG, encrypt=lambda payload: payload, decrypt=broken_decrypt)

        with pytest.raises(DecryptionError, match=f"Failed to decrypt component {row.id}"):
            reader.collection(_ORG).load(str(row.id))

    def test_any_other_failure_of_the_class_is_raised_as_itself(self, shop_connection: Component):
        reader = Store(catalog=il.Catalog.from_assets([FaultyShopConnection]))

        with pytest.raises(RuntimeError, match="a bug in the class"):
            reader.collection(_ORG).load(str(shop_connection.id))

    def test_a_drifted_component_fails_only_the_reads_that_build_it(self, store: Store, shop_connection: Component):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        without_connection = {
            key: definition for key, definition in _CATALOG.components.items() if key != "shop_connection"
        }
        reader = Store(catalog=il.Catalog(components=without_connection))

        source = _load(reader, shop)

        assert isinstance(source, Shop)
        assert source.bound_ids("connection") == [str(shop_connection.id)]
        with pytest.raises(ComponentLoadError, match=rf"Connection 'shop_connection' \({shop_connection.id}\)"):
            source.connection


class TestRelationTargets:
    """How a relation's targets reach the loaded component."""

    def test_a_parentless_target_is_bound_and_built_when_read(self, store: Store, shop_connection: Component):
        warehouse = store.components.create(_ORG, kind="destination", key="warehouse")
        shop = store.components.create(
            _ORG,
            kind="source",
            key="shop",
            relations={"connection": [shop_connection.id], "destinations": [warehouse.id]},
        )

        source = _load(store, shop)

        assert isinstance(source, Shop)
        assert source.connection.id == str(shop_connection.id)
        assert [target.id for target in source.destinations] == [str(warehouse.id)]

    def test_a_target_reached_twice_is_built_once(self, store: Store, shop_connection: Component):
        warehouse = store.components.create(_ORG, kind="destination", key="warehouse")
        shop = store.components.create(
            _ORG,
            kind="source",
            key="shop",
            relations={"connection": [shop_connection.id], "destinations": [warehouse.id]},
        )
        finance = store.components.create(
            _ORG, kind="source", key="finance", relations={"destinations": [warehouse.id]}
        )
        job = store.components.create(
            _ORG,
            kind="job",
            key="cron_job",
            config={"cron": "0 6 * * *"},
            relations={"targets": [shop.id, finance.id]},
        )

        loaded = _load(store, job)

        assert isinstance(loaded, il.Job)
        first, second = (target.destinations[0] for target in loaded.targets)
        assert first is second
        assert first.id == str(warehouse.id)

    def test_a_relation_name_the_class_does_not_declare_is_drift(
        self, store: Store, shop_connection: Component, component_db: Engine
    ):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        warehouse = store.components.create(_ORG, kind="destination", key="warehouse")
        with Session(component_db) as session:
            session.add(
                ComponentRelation(
                    from_id=shop.id,
                    relation="mystery",
                    to_id=warehouse.id,
                    org_id=_ORG,
                    from_kind="source",
                    to_kind="destination",
                )
            )
            session.commit()

        refusal = "ConfigError: Shop declares no field or relation 'mystery'"
        with pytest.raises(
            ComponentLoadError, match=rf"Source 'shop' \({shop.id}\) can no longer be loaded: {refusal}"
        ):
            _load(store, shop)

    def test_two_rows_under_a_single_valued_relation_is_drift(
        self, store: Store, shop_connection: Component, component_db: Engine
    ):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        # Hand-inserted: the store's own writes repoint a single-valued name
        # instead of accumulating, so only a rogue writer produces this row.
        rogue = store.components.create(_ORG, kind="connection", key="shop_connection", config={}, encrypted=False)
        with Session(component_db) as session:
            session.add(
                ComponentRelation(
                    from_id=shop.id,
                    relation="connection",
                    to_id=rogue.id,
                    org_id=_ORG,
                    from_kind="source",
                    to_kind="connection",
                )
            )
            session.commit()

        with pytest.raises(ComponentLoadError, match=r"Shop\.connection is single-valued"):
            _load(store, shop)


class TestSourceRoundTrip:
    """A source loads with its stored children, their ids and the bindings between them."""

    def test_a_loaded_source_keeps_its_ids_config_and_sibling_bindings(self, store: Store):
        row = store.components.create(_ORG, kind="source", key="demo_source", name="Demo", config={"hello": "there"})

        source = _load(store, row)

        assert isinstance(source, DemoSource)
        assert source.id == str(row.id)
        assert source.hello == "there"
        rows_by_key = {child.key: str(child.id) for child in row.children}
        assets_by_key = {asset.key: asset for asset in source.assets}
        assert {key: asset.id for key, asset in assets_by_key.items()} == rows_by_key
        e = assets_by_key["e"]
        assert {name: getattr(e, name).id for name in ("b", "c", "d")} == {name: rows_by_key[name] for name in "bcd"}

    def test_an_owned_asset_loads_through_its_source(self, store: Store):
        row = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        child = _child(row, "a")
        store.components.update(child.id, config={"enabled": False})

        asset = _load(store, child)

        assert isinstance(asset, il.Asset)
        assert asset.key == "a"
        assert asset.enabled is False
        assert asset.parent is not None
        assert asset.parent.id == str(row.id)

    def test_a_child_selection_loads_only_the_selected_assets(self, store: Store):
        row = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        store.components.update(row.id, children=["a", "b"])

        source = _load(store, row)

        assert isinstance(source, DemoSource)
        assert [asset.key for asset in source.assets] == ["a", "b"]
        assert _asset(source, "b").bound("a") is _asset(source, "a")


class TestCrossSourceUpstream:
    """A target outside the unit stays a ref until read, then builds through the collection."""

    def test_a_cross_source_upstream_is_built_when_read(self, store: Store, shop_connection: Component):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        finance = store.components.create(_ORG, kind="source", key="finance")
        shop_orders = _child(shop, "orders")
        store.relations.add(_child(finance, "revenue").id, relation="orders", to_id=shop_orders.id)

        source = _load(store, finance)

        orders = _asset(source, "revenue").bound("orders")
        assert isinstance(orders, il.Asset)
        assert orders.id == str(shop_orders.id)
        assert orders.parent is not None
        assert orders.parent.key == "shop"

    def test_an_owned_asset_reading_another_source_loads(self, store: Store, shop_connection: Component):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        finance = store.components.create(_ORG, kind="source", key="finance")
        shop_orders = _child(shop, "orders")
        revenue_row = _child(finance, "revenue")
        store.relations.add(revenue_row.id, relation="orders", to_id=shop_orders.id)

        revenue = _load(store, revenue_row)

        assert isinstance(revenue, il.Asset)
        bound = revenue.bound("orders")
        assert isinstance(bound, il.Asset)
        assert bound.id == str(shop_orders.id)

    def test_a_shared_upstream_reached_twice_is_built_once(
        self, store: Store, shop_connection: Component, component_db: Engine
    ):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        finance = store.components.create(_ORG, kind="source", key="finance")
        shop_orders = _child(shop, "orders")
        store.relations.add(_child(finance, "revenue").id, relation="orders", to_id=shop_orders.id)
        store.relations.add(_child(finance, "cogs").id, relation="orders", to_id=shop_orders.id)
        source = _load(store, finance)

        with _statements(component_db) as first:
            revenue_orders = _asset(source, "revenue").bound("orders")
        with _statements(component_db) as second:
            cogs_orders = _asset(source, "cogs").bound("orders")

        assert isinstance(revenue_orders, il.Asset)
        assert revenue_orders is cogs_orders
        assert len(first) == 1
        assert second == []

    def test_a_cycle_between_two_sources_binds_both_ways(
        self, store: Store, shop_connection: Component, component_db: Engine
    ):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        finance = store.components.create(_ORG, kind="source", key="finance")
        shop_orders = _child(shop, "orders")
        revenue = _child(finance, "revenue")
        store.relations.add(revenue.id, relation="orders", to_id=shop_orders.id)
        store.relations.add(shop_orders.id, relation="back", to_id=revenue.id)
        collection = store.collection(_ORG)

        with _statements(component_db) as loading:
            [source] = collection.load(str(shop.id))
        orders = _asset(source, "orders")
        with _statements(component_db) as reading:
            back = orders.bound("back")
        with _statements(component_db) as reading_back:
            returned = back.bound("orders") if isinstance(back, il.Asset) else None

        assert isinstance(back, il.Asset)
        assert back.id == str(revenue.id)
        assert returned is orders
        assert (len(loading), len(reading), len(reading_back)) == (1, 1, 0)

    def test_a_cycle_through_parentless_components_binds_both_ways(self, store: Store, component_db: Engine):
        first = store.components.create(_ORG, kind="fake_chain", key="fake_chain", name="First")
        second = store.components.create(_ORG, kind="fake_chain", key="fake_chain", name="Second")
        with Session(component_db) as session:
            for source_row, target_row in ((first, second), (second, first)):
                session.add(
                    ComponentRelation(
                        from_id=source_row.id,
                        relation="links",
                        to_id=target_row.id,
                        org_id=_ORG,
                        from_kind="fake_chain",
                        to_kind="fake_chain",
                    )
                )
            session.commit()

        built = _load(store, first)

        assert isinstance(built, FakeChain)
        [linked] = built.links
        assert isinstance(linked, FakeChain)
        assert linked.id == str(second.id)
        assert linked.links == [built]
        assert linked.links[0] is built

    def test_a_reference_to_a_drifted_component_fails_only_when_read(self, store: Store, shop_connection: Component):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        finance = store.components.create(_ORG, kind="source", key="finance")
        store.relations.add(_child(finance, "revenue").id, relation="orders", to_id=_child(shop, "orders").id)
        reader = Store(catalog=il.Catalog.from_assets([DemoSource, demo_asset, Finance, Warehouse]))

        source = _load(reader, finance)

        with pytest.raises(ComponentLoadError, match=rf"Source 'shop' \({shop.id}\)"):
            _asset(source, "revenue").bound("orders")


class TestStandaloneAsset:
    """A parentless asset is its own unit."""

    def test_a_standalone_asset_loads_alone(self, store: Store):
        row = store.components.create(_ORG, kind="asset", key="demo_asset", config={"enabled": False})

        asset = _load(store, row)

        assert isinstance(asset, il.Asset)
        assert asset.key == "demo_asset"
        assert asset.id == str(row.id)
        assert asset.enabled is False
        assert asset.parent is None


class TestJobs:
    """A job loads alone; its targets build when read."""

    def test_a_job_reads_back_its_config_and_targets(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        row = store.components.create(
            _ORG,
            kind="job",
            key="cron_job",
            name="Demo Daily",
            config={"cron": "0 6 * * *", "enabled": True},
            relations={"targets": [source.id]},
        )

        job = _load(store, row)

        assert isinstance(job, il.CronJob)
        assert (job.id, job.cron, job.enabled) == (str(row.id), "0 6 * * *", True)
        assert job.bound_ids("targets") == [str(source.id)]

    def test_a_jobs_targets_are_built_when_read(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        standalone = store.components.create(_ORG, kind="asset", key="demo_asset")
        row = store.components.create(
            _ORG,
            kind="job",
            key="cron_job",
            name="Demo Daily",
            config={"cron": "0 6 * * *"},
            relations={"targets": [source.id, standalone.id]},
        )

        job = _load(store, row)

        assert isinstance(job, il.CronJob)
        assert job.cron == "0 6 * * *"
        assert {target.key for target in job.targets} == {"demo_source", "demo_asset"}
        assert {asset.key for asset in il.DAG(*job.targets).operations} == {"a", "b", "c", "d", "e", "demo_asset"}

    def test_a_target_owned_by_a_source_is_built_with_its_source(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        row = store.components.create(
            _ORG,
            kind="job",
            key="cron_job",
            name="Demo Daily",
            config={"cron": "0 6 * * *"},
            relations={"targets": [_child(source, "a").id]},
        )

        job = _load(store, row)

        assert isinstance(job, il.CronJob)
        [target] = job.targets
        assert target.key == "a"
        assert target.parent is not None
        assert target.parent.key == "demo_source"

    def test_a_drifted_target_fails_only_the_read_of_the_targets(self, component_db: Engine):
        writer = Store(catalog=il.Catalog.from_assets([DemoSource]))
        source = writer.components.create(_ORG, kind="source", key="demo_source")
        row = writer.components.create(
            _ORG, kind="job", key="cron_job", config={"cron": "0 6 * * *"}, relations={"targets": [source.id]}
        )
        reader = Store(catalog=il.Catalog.from_assets([]))

        job = _load(reader, row)

        assert isinstance(job, il.CronJob)
        with pytest.raises(ComponentLoadError, match=rf"Source 'demo_source' \({source.id}\) can no longer be loaded"):
            job.targets


class TestOpenVocabulary:
    """A novel kind and relation name load with no per-kind code."""

    def test_a_custom_relation_name_round_trips(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        row = store.components.create(
            _ORG, kind="fake_chain", key="fake_chain", name="L", relations={"links": [source.id]}
        )

        chain = _load(store, row)

        assert isinstance(chain, FakeChain)
        assert [linked.key for linked in chain.links] == ["demo_source"]
        assert chain.links[0].id == str(source.id)


def _edges(store: Store, org_id: UUID = _ORG) -> set[tuple[str, str, str]]:
    """List an organisation's asset-to-asset relations on a fresh collection.

    Args:
        store: The store the collection is taken from.
        org_id: The organisation listed.

    Returns:
        Each edge as ``(from_id, relation, to_id)``.
    """
    listed = store.collection(org_id).edges(RelationQuery(from_kind="asset", to_kind="asset", limit=None)).items
    return {(edge.from_id, edge.relation, edge.to_id) for edge in listed}


def _matched(store: Store, from_id: UUID, name: str) -> set[str]:
    """The targets one relation of one component lists, on a fresh collection.

    Args:
        store: The store the collection is taken from.
        from_id: The component whose relation is read.
        name: The relation name.

    Returns:
        The target ids.
    """
    edges = store.collection(_ORG).edges(RelationQuery(relation=name)).items
    return {edge.to_id for edge in edges if edge.from_id == str(from_id)}


@pytest.fixture
def wire_connection(store: Store) -> Component:
    """A plaintext connection row the wire sources accept.

    Returns:
        The created connection component.
    """
    return store.components.create(_ORG, kind="connection", key="wire_connection", config={}, encrypted=False)


@pytest.fixture
def upstream_org(store: Store) -> SimpleNamespace:
    """An organisation where a rollup could read two providers' campaigns and a shop's orders.

    Returns:
        The rows: the rollup source and its ``totals`` and ``base``, both
        providers and their ``campaigns``, the shop and its ``orders``.
    """
    provider_a = store.components.create(_ORG, kind="source", key="first_campaign_source")
    provider_b = store.components.create(_ORG, kind="source", key="second_campaign_source")
    shop = store.components.create(_ORG, kind="source", key="upstream_shop")
    rollup = store.components.create(_ORG, kind="source", key="upstream_rollup")
    return SimpleNamespace(
        rollup=rollup,
        totals=_child(rollup, "totals"),
        base=_child(rollup, "base"),
        shop=shop,
        orders=_child(shop, "orders"),
        provider_a=provider_a,
        provider_b=provider_b,
        a_campaigns=_child(provider_a, "campaigns"),
        b_campaigns=_child(provider_b, "campaigns"),
    )


class TestEdges:
    """``edges`` filters by name and by either endpoint's kind, and counts the whole listing."""

    def test_filters_by_kinds(self, store: Store, wire_connection: Component):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        store.components.create(_ORG, kind="asset", key="guard_required", relations={"up": [upstream.id]})
        store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [wire_connection.id]}
        )

        rows = store.collection(_ORG).edges(RelationQuery(from_kind="asset", to_kind="asset", limit=None)).items

        assert {row.relation for row in rows} == {"up"}

    def test_filters_by_name(self, store: Store, wire_connection: Component):
        store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [wire_connection.id]}
        )
        collection = store.collection(_ORG)

        assert len(collection.edges(RelationQuery(relation="connection", limit=None)).items) == 1
        assert collection.edges(RelationQuery(relation="up", limit=None)).items == []

    def test_filters_by_destination(self, store: Store, wire_connection: Component):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        store.components.create(_ORG, kind="asset", key="guard_required", relations={"up": [upstream.id]})
        store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [wire_connection.id]}
        )

        rows = store.collection(_ORG).edges(RelationQuery(to_id=[wire_connection.id], limit=None)).items

        assert [(row.relation, row.to_id) for row in rows] == [("connection", str(wire_connection.id))]

    def test_is_scoped_to_the_organisation(self, store: Store, wire_connection: Component):
        store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [wire_connection.id]}
        )

        page = store.collection(uuid4()).edges(RelationQuery(limit=None))

        assert page.items == []
        assert page.total == 0

    def test_a_window_reports_the_whole_count(self, store: Store, wire_connection: Component):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        store.components.create(_ORG, kind="asset", key="guard_required", relations={"up": [upstream.id]})
        store.components.create(_ORG, kind="asset", key="guard_optional", relations={"up": [upstream.id]})
        store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [wire_connection.id]}
        )
        collection = store.collection(_ORG)

        everything = collection.edges(RelationQuery(limit=1))
        ups = collection.edges(RelationQuery(relation="up", limit=1))

        assert len(everything.items) == 1
        assert everything.total == 3
        assert len(ups.items) == 1
        assert ups.total == 2

    def test_a_listing_reads_the_organisation_in_two_statements(self, store: Store, component_db: Engine):
        instance = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        consumer = store.components.create(_ORG, kind="source", key="consumer_source")
        query = RelationQuery(from_kind="asset", to_kind="asset", limit=1, offset=1)

        with _statements(component_db) as unnarrowed:
            page = store.collection(_ORG).edges(query)
        store.relations.add(consumer.id, relation=il.UPSTREAM, to_id=instance.id)
        collection = store.collection(_ORG)
        with _statements(component_db) as narrowed:
            narrowed_page = collection.edges(query)
        with _statements(component_db) as again:
            collection.edges(RelationQuery(limit=None))

        assert page.total == narrowed_page.total == 3
        assert len(unnarrowed) == len(narrowed) == 2
        assert again == []

    def test_a_page_keeps_the_order_and_total_of_the_whole_listing(self, store: Store, shop_connection: Component):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        finance = store.components.create(_ORG, kind="source", key="finance")
        store.relations.add(finance.id, relation=il.UPSTREAM, to_id=shop.id)
        collection = store.collection(_ORG)

        every = collection.edges(RelationQuery(limit=None)).items
        pages = [collection.edges(RelationQuery(limit=2, offset=offset)) for offset in (0, 2, 4)]

        assert len(every) == 5
        assert every == sorted(every, key=lambda edge: (edge.from_id, edge.relation, edge.to_id))
        assert every == sorted(every, key=lambda edge: (UUID(edge.from_id), edge.relation, UUID(edge.to_id)))
        assert [page.items for page in pages] == [every[0:2], every[2:4], every[4:5]]
        assert {page.total for page in pages} == {5}

    def test_a_listing_decrypts_nothing(self, component_db: Engine):
        decrypted: list[bytes] = []

        def decrypt(payload: bytes) -> bytes:
            decrypted.append(payload)
            return payload[::-1]

        store = Store(catalog=_CATALOG, encrypt=lambda payload: payload[::-1], decrypt=decrypt)
        connection = store.components.create(_ORG, kind="connection", key="shop_connection", config={})
        store.components.create(_ORG, kind="source", key="shop", relations={"connection": [connection.id]})
        store.components.create(_ORG, kind="source", key="finance")
        assert connection.encrypted
        decrypted.clear()

        listed = store.collection(_ORG).edges(RelationQuery(limit=None)).items

        assert len(listed) == 4
        assert decrypted == []

    def test_a_listing_never_fails_on_a_drifted_component(self, component_db: Engine):
        writer = Store(catalog=_CATALOG, encrypt=lambda payload: payload, decrypt=lambda payload: payload)
        connection = writer.components.create(_ORG, kind="connection", key="shop_connection", config={})
        shop = writer.components.create(_ORG, kind="source", key="shop", relations={"connection": [connection.id]})
        finance = writer.components.create(_ORG, kind="source", key="finance")
        writer.components.create(_ORG, kind="connection", key="sealed_connection", config={"port": "s3cret-value"})
        without_shop = {key: definition for key, definition in _CATALOG.components.items() if key != "shop"}

        def broken_decrypt(payload: bytes) -> bytes:
            raise InvalidToken

        reader = Store(
            catalog=il.Catalog(components=without_shop), encrypt=lambda payload: payload, decrypt=broken_decrypt
        )

        listed = reader.collection(_ORG).edges(RelationQuery(limit=None)).items
        live = writer.collection(_ORG).edges(RelationQuery(limit=None)).items

        assert [(edge.from_id, edge.relation, edge.to_id) for edge in listed] == [
            (str(shop.id), "connection", str(connection.id))
        ]
        assert (str(_child(finance, "revenue").id), "orders", str(_child(shop, "orders").id)) in {
            (edge.from_id, edge.relation, edge.to_id) for edge in live
        }


class TestAutomaticEdges:
    """An upstream relation holding no row lists every matching asset of the organisation."""

    def test_automatic_lists_every_matching_asset_of_the_organisation(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        second = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        qualified = _child(store.components.create(_ORG, kind="source", key="consumer_source"), "qualified")

        assert {(src, dst) for src, name, dst in _edges(store) if src == str(qualified.id) and name == "rows"} == {
            (str(qualified.id), str(_child(first, "rows").id)),
            (str(qualified.id), str(_child(second, "rows").id)),
        }

    def test_automatic_skips_a_relation_with_a_curated_row(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        qualified = _child(store.components.create(_ORG, kind="source", key="consumer_source"), "qualified")
        store.relations.add(qualified.id, relation="rows", to_id=_child(first, "rows").id)

        query = RelationQuery(relation="rows", from_kind="asset", limit=None)
        listed = store.collection(_ORG).edges(query).items
        assert {edge.to_id for edge in listed if edge.from_id == str(qualified.id)} == {str(_child(first, "rows").id)}

    def test_automatic_matches_a_disabled_asset_but_never_a_drifted_one(self, store: Store, component_db: Engine):
        disabled = store.components.create(
            _ORG, kind="source", key="instance_source", config={"account_id": "a", "enabled": False}
        )
        drifted = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        wild = _child(store.components.create(_ORG, kind="source", key="consumer_source"), "wild")
        with Session(component_db) as session:
            row = session.get(Component, drifted.id)
            assert row is not None
            row.key = "gone_source"
            session.add(row)
            session.commit()

        assert {dst for src, name, dst in _edges(store) if src == str(wild.id)} == {str(_child(disabled, "rows").id)}

    def test_automatic_never_crosses_organisations(self, store: Store):
        store.components.create(uuid4(), kind="source", key="instance_source", config={"account_id": "a"})
        qualified = _child(store.components.create(_ORG, kind="source", key="consumer_source"), "qualified")

        assert not any(src == str(qualified.id) for src, _, _ in _edges(store))

    def test_a_disabled_owner_keeps_its_automatic_edges(self, store: Store):
        instance = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        qualified = _child(store.components.create(_ORG, kind="source", key="consumer_source"), "qualified")
        store.components.merge_config(qualified.id, {"enabled": False})

        assert {(name, dst) for src, name, dst in _edges(store) if src == str(qualified.id)} == {
            ("rows", str(_child(instance, "rows").id))
        }

    def test_a_single_valued_relation_lists_every_match(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        second = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        reader = store.components.create(_ORG, kind="asset", key="single_reader")

        assert {(name, dst) for src, name, dst in _edges(store) if src == str(reader.id)} == {
            ("rows", str(_child(first, "rows").id)),
            ("rows", str(_child(second, "rows").id)),
        }

    def test_a_listing_returns_rows_and_matches_in_one_window(self, store: Store, wire_connection: Component):
        store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        store.components.create(_ORG, kind="source", key="consumer_source")
        collection = store.collection(_ORG)
        every = collection.edges(RelationQuery(from_kind="asset", to_kind="asset", limit=None)).items

        page = collection.edges(RelationQuery(from_kind="asset", to_kind="asset", limit=1, offset=1))
        assert page.total == len(every) == 3
        assert [(edge.from_id, edge.to_id) for edge in page.items] == [(every[1].from_id, every[1].to_id)]

    def test_creating_a_source_writes_no_sibling_rows(self, store: Store, component_db: Engine):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")

        with Session(component_db) as session:
            stored = session.exec(
                select(ComponentRelation).where(ComponentRelation.from_id == _child(source, "totals").id)
            ).all()
        assert stored == []
        assert _edges(store) == {(str(_child(source, "totals").id), "rows", str(_child(source, "rows").id))}

    def test_a_relation_reaching_a_parentless_asset_matches_it_as_well(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        instance = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        reach = store.components.create(_ORG, kind="asset", key="mixed_reach")

        assert {dst for src, name, dst in _edges(store) if src == str(reach.id) and name == "up"} == {
            str(upstream.id),
            str(_child(instance, "rows").id),
        }

    def test_a_listing_filters_matches_by_name_and_destination(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        second = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        consumer = store.components.create(_ORG, kind="source", key="consumer_source")

        query = RelationQuery(relation="rows", to_id=[_child(second, "rows").id], limit=None)
        listed = store.collection(_ORG).edges(query).items

        assert {(edge.from_id, edge.to_id) for edge in listed} == {
            (str(_child(consumer, "qualified").id), str(_child(second, "rows").id)),
            (str(_child(consumer, "wild").id), str(_child(second, "rows").id)),
            (str(_child(second, "totals").id), str(_child(second, "rows").id)),
        }
        assert str(_child(first, "rows").id) not in {edge.to_id for edge in listed}


class TestSiblingEdges:
    """A relation its source wires to a sibling lists that sibling only."""

    def test_creating_a_source_wires_its_sibling_relations(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")

        (row,) = store.collection(_ORG).edges(RelationQuery(relation="rows", limit=None)).items
        assert (row.from_id, row.to_id) == (str(_child(source, "totals").id), str(_child(source, "rows").id))

    def test_two_declared_keys_on_a_single_valued_relation_wire_one_edge(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="two_key_source")

        (row,) = store.collection(_ORG).edges(RelationQuery(relation="rows", limit=None)).items
        sibling_key = TwoKeySource.sibling_bindings()["totals"]["rows"]
        assert (row.from_id, row.to_id) == (str(_child(source, "totals").id), str(_child(source, sibling_key).id))

    def test_a_key_naming_the_assets_own_key_wires_no_self_edge(self, store: Store):
        store.components.create(_ORG, kind="source", key="self_key_source")

        assert SelfKeySource.sibling_bindings() == {}
        assert store.collection(_ORG).edges(RelationQuery(limit=None)).items == []

    def test_a_relation_mixing_bare_and_qualified_keys_wires_the_bare_one(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="mixed_key_source")

        (row,) = store.collection(_ORG).edges(RelationQuery(relation="rows", limit=None)).items
        assert (row.from_id, row.to_id) == (str(_child(source, "totals").id), str(_child(source, "rows").id))

    def test_a_relation_mixing_bare_and_qualified_keys_reads_its_sibling_only(self, store: Store):
        store.components.create(_ORG, kind="source", key="wire_up_source")
        source = store.components.create(_ORG, kind="source", key="mixed_key_source")

        listed = store.collection(_ORG).edges(RelationQuery(relation="rows", limit=None)).items
        assert {edge.to_id for edge in listed if edge.from_id == str(_child(source, "totals").id)} == {
            str(_child(source, "rows").id)
        }

    def test_a_qualified_key_naming_its_own_source_reads_its_own_sibling_only(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="qualified_sibling_source", config={"account_id": "a"})
        second = store.components.create(
            _ORG, kind="source", key="qualified_sibling_source", config={"account_id": "b"}
        )

        listed = store.collection(_ORG).edges(RelationQuery(relation="rows", limit=None)).items
        assert {(edge.from_id, edge.to_id) for edge in listed} == {
            (str(_child(first, "totals").id), str(_child(first, "rows").id)),
            (str(_child(second, "totals").id), str(_child(second, "rows").id)),
        }

    def test_the_wiring_reads_the_siblings_the_instance_stores(self, store: Store):
        upstream = store.components.create(_ORG, kind="source", key="wire_up_source")
        two_keys = store.components.create(_ORG, kind="source", key="two_key_source", children=["first", "totals"])
        mixed = store.components.create(_ORG, kind="source", key="mixed_key_source", children=["totals"])

        listed = store.collection(_ORG).edges(RelationQuery(relation="rows", limit=None)).items

        assert {(edge.from_id, edge.to_id) for edge in listed} == {
            (str(_child(upstream, "totals").id), str(_child(upstream, "rows").id)),
            (str(_child(two_keys, "totals").id), str(_child(two_keys, "first").id)),
            (str(_child(mixed, "totals").id), str(_child(upstream, "rows").id)),
        }


class TestUpstreamSourceEdges:
    """A source's or an asset's upstream sources narrow what its relations list to their assets."""

    def test_a_sources_upstream_sources_narrow_the_listing(self, store: Store, upstream_org: SimpleNamespace):
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)

        assert _matched(store, upstream_org.totals.id, "campaigns") == {str(upstream_org.a_campaigns.id)}

    def test_an_assets_own_upstream_sources_replace_its_sources(self, store: Store, upstream_org: SimpleNamespace):
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)
        store.relations.add(upstream_org.totals.id, relation=il.UPSTREAM, to_id=upstream_org.provider_b.id)

        assert _matched(store, upstream_org.totals.id, "campaigns") == {str(upstream_org.b_campaigns.id)}

    def test_upstream_sources_naming_none_of_a_relations_sources_read_nothing(
        self, store: Store, upstream_org: SimpleNamespace
    ):
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)

        assert _matched(store, upstream_org.totals.id, "orders") == set()

    def test_upstream_sources_leave_sibling_edges_alone(self, store: Store, upstream_org: SimpleNamespace):
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)

        assert _matched(store, upstream_org.totals.id, "base") == {str(upstream_org.base.id)}

    def test_without_upstream_sources_every_match_is_listed(self, store: Store, upstream_org: SimpleNamespace):
        assert _matched(store, upstream_org.totals.id, "campaigns") == {
            str(upstream_org.a_campaigns.id),
            str(upstream_org.b_campaigns.id),
        }
        assert _matched(store, upstream_org.totals.id, "orders") == {str(upstream_org.orders.id)}

    def test_upstream_sources_are_listed_as_rows(self, store: Store, upstream_org: SimpleNamespace):
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)

        rows = store.collection(_ORG).edges(RelationQuery(relation=il.UPSTREAM)).items
        assert [(edge.from_id, edge.to_id, edge.to_kind) for edge in rows] == [
            (str(upstream_org.rollup.id), str(upstream_org.provider_a.id), "source")
        ]

    def test_a_parentless_assets_own_upstream_sources_narrow_other_sources_and_keep_parentless_siblings(
        self, store: Store
    ):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        first = store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "a"})
        store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": "b"})
        reach = store.components.create(_ORG, kind="asset", key="mixed_reach")
        store.relations.add(reach.id, relation=il.UPSTREAM, to_id=first.id)

        assert {dst for src, name, dst in _edges(store) if src == str(reach.id) and name == "up"} == {
            str(upstream.id),
            str(_child(first, "rows").id),
        }

    def test_a_parentless_owner_without_upstream_sources_keeps_its_edges_when_another_component_binds_some(
        self, store: Store, upstream_org: SimpleNamespace
    ):
        matcher = store.components.create(_ORG, kind="asset", key="matcher")
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)

        assert _matched(store, matcher.id, "campaigns") == {
            str(upstream_org.a_campaigns.id),
            str(upstream_org.b_campaigns.id),
        }

    def test_a_wildcard_reaching_a_sibling_keeps_it_under_upstream_sources(self, store: Store):
        first = store.components.create(_ORG, kind="source", key="first_campaign_source")
        store.components.create(_ORG, kind="source", key="second_campaign_source")
        wild = store.components.create(_ORG, kind="source", key="wild_sibling_source")
        store.relations.add(wild.id, relation=il.UPSTREAM, to_id=first.id)

        assert _matched(store, _child(wild, "totals").id, "campaigns") == {
            str(_child(first, "campaigns").id),
            str(_child(wild, "campaigns").id),
        }


class TestRunComposition:
    """A run's target composes with what core's DAG binds from the organisation."""

    @staticmethod
    def _target(store: Store, component: Component) -> tuple[il.Source | il.Asset, Collection]:
        """Load a run's target on a fresh collection of the tests' organisation.

        Args:
            store: The store the collection is taken from.
            component: The target's row.

        Returns:
            The loaded target and the collection a DAG over it matches in.
        """
        collection = store.collection(_ORG)
        [target] = collection.load(str(component.id))
        assert isinstance(target, il.Source | il.Asset)
        return target, collection

    # -- The organisation's matches --------------------------------------------

    def test_a_dag_binds_an_unbound_upstream_to_the_organisations_match(
        self, store: Store, shop_connection: Component, component_db: Engine
    ):
        shop = store.components.create(_ORG, kind="source", key="shop", relations={"connection": [shop_connection.id]})
        finance = store.components.create(_ORG, kind="source", key="finance")
        target, collection = self._target(store, finance)
        assert _asset(target, "revenue").bound_ids("orders") == []

        il.DAG(*target.operations(), collection=collection)

        orders = _asset(target, "revenue").bound("orders")
        assert isinstance(orders, il.Asset) and orders.id == str(_child(shop, "orders").id)
        with Session(component_db) as session:
            assert session.exec(select(ComponentRelation).where(ComponentRelation.from_kind == "asset")).all() == []

    def test_an_unmatched_required_relation_is_left_for_the_dag_to_refuse(self, store: Store):
        finance = store.components.create(_ORG, kind="source", key="finance")
        target, collection = self._target(store, finance)

        with pytest.raises(ConfigError, match="'orders' is unbound and non-optional"):
            il.DAG(*target.operations(), collection=collection)
        assert _asset(target, "revenue").bound("orders") is None

    def test_a_single_valued_relation_matching_several_assets_is_refused_naming_them(self, store: Store):
        instances = [
            store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": account})
            for account in ("a", "b")
        ]
        reader = store.components.create(_ORG, kind="asset", key="single_reader")
        target, collection = self._target(store, reader)

        with pytest.raises(DAGError, match="relation 'rows' of asset 'single_reader' matches 2 assets") as raised:
            il.DAG(*target.operations(), collection=collection)
        for instance in instances:
            assert f"instance_source.rows#{str(_child(instance, 'rows').id)[:8]}" in str(raised.value)

    def test_a_dag_leaves_a_disabled_assets_upstreams_alone(self, store: Store):
        for account in ("a", "b"):
            store.components.create(_ORG, kind="source", key="instance_source", config={"account_id": account})
        reader = store.components.create(_ORG, kind="asset", key="single_reader", config={"enabled": False})
        target, collection = self._target(store, reader)

        il.DAG(*target.operations(), collection=collection)

        assert target.bound("rows") is None

    def test_a_parentless_asset_reads_the_parentless_asset_it_names(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream")
        target, collection = self._target(store, store.components.create(_ORG, kind="asset", key="guard_required"))

        il.DAG(*target.operations(), collection=collection)

        bound = target.bound("up")
        assert isinstance(bound, il.Asset) and bound.id == str(upstream.id)

    # -- Siblings --------------------------------------------------------------

    def test_siblings_bind_without_rows(self, store: Store, component_db: Engine):
        target, collection = self._target(store, store.components.create(_ORG, kind="source", key="demo_source"))

        il.DAG(*target.operations(), collection=collection)

        assert _asset(target, "b").bound("a") is _asset(target, "a")
        with Session(component_db) as session:
            assert session.exec(select(ComponentRelation)).all() == []

    def test_siblings_cost_the_dag_no_statement(self, store: Store, component_db: Engine):
        target, collection = self._target(store, store.components.create(_ORG, kind="source", key="demo_source"))

        with _statements(component_db) as sent:
            il.DAG(*target.operations(), collection=collection)

        assert sent == []

    # -- Upstream sources ------------------------------------------------------

    def test_a_relation_reads_only_its_sources_upstream_sources(self, store: Store, rollup_org: SimpleNamespace):
        store.relations.add(rollup_org.rollup.id, relation=il.UPSTREAM, to_id=rollup_org.provider_a.id)
        target, collection = self._target(store, rollup_org.rollup)

        il.DAG(*target.operations(), collection=collection)

        campaigns = _asset(target, "totals").bound("campaigns")
        assert isinstance(campaigns, list)
        assert [asset.id for asset in campaigns] == [str(_child(rollup_org.provider_a, "campaigns").id)]

    def test_upstream_sources_naming_none_of_a_relations_sources_leave_it_unbound_and_siblings_bound(
        self, store: Store, upstream_org: SimpleNamespace
    ):
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)
        target, collection = self._target(store, upstream_org.rollup)

        il.DAG(*target.operations(), collection=collection)

        totals = _asset(target, "totals")
        assert totals.bound("orders") is None
        assert totals.bound("base") is _asset(target, "base")

    def test_the_upstream_sources_are_bound(self, store: Store, rollup_org: SimpleNamespace):
        store.relations.add(rollup_org.rollup.id, relation=il.UPSTREAM, to_id=rollup_org.provider_a.id)
        target, collection = self._target(store, rollup_org.rollup)

        il.DAG(*target.operations(), collection=collection)

        campaigns, upstream = _asset(target, "totals").bound("campaigns"), target.bound(il.UPSTREAM)
        assert isinstance(campaigns, list) and isinstance(upstream, list)
        assert [source.id for source in upstream] == [str(rollup_org.provider_a.id)]
        assert campaigns[0].parent is upstream[0]

    def test_a_parentless_assets_own_upstream_sources_narrow_what_it_reads(
        self, store: Store, rollup_org: SimpleNamespace
    ):
        matcher = store.components.create(_ORG, kind="asset", key="matcher")
        store.relations.add(matcher.id, relation=il.UPSTREAM, to_id=rollup_org.provider_a.id)
        target, collection = self._target(store, matcher)

        il.DAG(*target.operations(), collection=collection)

        campaigns = target.bound("campaigns")
        assert isinstance(campaigns, list)
        assert [asset.id for asset in campaigns] == [str(_child(rollup_org.provider_a, "campaigns").id)]

    def test_a_runs_dag_never_widens_a_relation_its_upstream_sources_left_empty(
        self, store: Store, upstream_org: SimpleNamespace
    ):
        store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=upstream_org.provider_a.id)
        collection = store.collection(_ORG)
        rollup, shop = collection.load(str(upstream_org.rollup.id), str(upstream_org.shop.id))
        assert isinstance(rollup, il.Source) and isinstance(shop, il.Source)

        dag = il.DAG(*rollup.operations(), *shop.operations(), collection=collection)
        restored = il.DAG.from_spec(dag.to_spec(), catalog=_CATALOG)

        for graph in (dag, restored):
            totals = next(operation for operation in graph.operations if operation.key == "totals")
            assert totals.bound("orders") is None

    def test_upstream_sources_add_no_statement_to_a_composition(
        self, store: Store, upstream_org: SimpleNamespace, component_db: Engine
    ):
        def compose() -> list[str]:
            with _statements(component_db) as sent:
                target, collection = self._target(store, upstream_org.rollup)
                il.DAG(*target.operations(), collection=collection)
            return sent

        unnarrowed = compose()
        for provider in (upstream_org.provider_a, upstream_org.provider_b, upstream_org.shop):
            store.relations.add(upstream_org.rollup.id, relation=il.UPSTREAM, to_id=provider.id)
        narrowed = compose()

        assert len(narrowed) <= len(unnarrowed)

    def test_an_upstream_source_builds_once(self, store: Store, rollup_org: SimpleNamespace, component_db: Engine):
        store.relations.add(rollup_org.rollup.id, relation=il.UPSTREAM, to_id=rollup_org.provider_a.id)
        target, collection = self._target(store, rollup_org.rollup)
        il.DAG(*target.operations(), collection=collection)

        with _statements(component_db) as sent:
            upstream, campaigns = target.bound(il.UPSTREAM), _asset(target, "totals").bound("campaigns")

        assert isinstance(upstream, list) and isinstance(campaigns, list)
        assert campaigns[0].parent is upstream[0]
        assert sent == []
        assert isinstance(collection.get(str(rollup_org.provider_b.id)), il.ComponentRef)
