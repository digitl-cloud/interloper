"""Tests for ``interloper.dag.base``."""

# Note: no ``from __future__ import annotations``. The fixtures below define
# ``data()`` methods whose parameter annotations must be real classes (not lazy
# strings) for ``Asset._collect`` to infer their relations.

import datetime as dt
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest

import interloper as il
from interloper.dag import DAG, DAGSpec
from interloper.errors import (
    AssetNotFoundError,
    CircularDependencyError,
    ConfigError,
    DAGError,
)
from interloper.partitioning import ListPartitionConfig, PartitionConfig
from interloper.runner import ExecutionStatus
from interloper.serializable import Spec
from tests.conftest import LazyCollection

# -- Minimal asset/source fixtures used by small-topology tests ----------------


class FakeAsset(il.Asset):
    """Plain asset fixture; its optional relation accepts any asset."""

    feed: il.Asset | None = il.Relation("asset", optional=True)


class FakeOtherAsset(il.Asset):
    """Second asset class used for subclass-identity and list tests."""

    feed: il.Asset | None = il.Relation("asset", optional=True)


class FakeThirdAsset(il.Asset):
    """Third asset class used for multi-level topology tests."""

    feed: il.Asset | None = il.Relation("asset", optional=True)


class FakePartitionedAsset(il.Asset):
    """Partitioned asset used for partition-dependency validation tests."""

    partitioning: ClassVar[PartitionConfig | None] = ListPartitionConfig(column="day", values=("x",))


class FakeDefinitionAsset(il.Asset):
    """Asset that reads no upstream data, the shape of a reference."""

    compute = None
    storage = il.External()
    feed: il.Asset | None = il.Relation("asset", optional=True)


class FakeAssetRequiringFake(il.Asset):
    """Asset whose relation expects an upstream keyed ``fake_asset``."""

    feed: FakeAsset = il.Relation("asset", "fake_asset")


class FakeAssetOptionallyRequiringFake(il.Asset):
    """Asset whose optional relation expects ``fake_asset`` but tolerates its absence."""

    feed: FakeAsset | None = il.Relation("asset", "fake_asset", optional=True)


class FakeSource(il.Source):
    """Small source with two nested assets used for source-flattening tests."""

    class FakeFirst(il.Asset):
        """First nested asset."""

    class FakeSecond(il.Asset):
        """Second nested asset that depends on the first via parameter name."""

        def data(self, fake_first: il.Upstream) -> Any:  # pragma: no cover
            return None


class FakeShop(il.Source):
    """Upstream source with an ``orders`` asset."""

    class Orders(il.Asset):
        """Orders."""


class FakeFinance(il.Source):
    """Downstream source depending on ``fake_shop.orders`` by qualified key."""

    class Revenue(il.Asset):
        """Revenue."""

        orders: il.Asset = il.Relation("asset", "fake_shop.orders")

        def data(self, orders: il.Upstream) -> Any:  # pragma: no cover
            return None


class FakeProviderA(il.Source):
    """First provider with a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaigns."""


class FakeProviderB(il.Source):
    """Second provider with a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaigns."""


class FakeMatcher(il.Asset):
    """Standalone fan-in over every ``campaigns`` asset."""

    campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True)

    def data(self, campaigns: list[il.Upstream]) -> Any:  # pragma: no cover
        return None


class FakePairSource(il.Source):
    """Source whose second asset depends on its first by bare key.

    The sibling relation is declared optional so a test can clear the binding
    the source made at construction and watch the DAG resolve it again.
    """

    class First(il.Asset):
        """Upstream."""

    class Second(il.Asset):
        """Downstream."""

        first: il.Asset | None = il.Relation("asset", "first", optional=True)

        def data(self, first: il.Upstream) -> Any:  # pragma: no cover
            return None


class FakeDaily(il.Asset):
    """Daily asset."""

    partitioning: ClassVar[PartitionConfig | None] = il.TimePartitionConfig(column="date")
    feed: il.Asset | None = il.Relation("asset", optional=True)


class FakeSnapshot(il.Asset):
    """Daily snapshot asset."""

    partitioning: ClassVar[PartitionConfig | None] = il.SnapshotPartitionConfig(column="date")


class FakeMonthly(il.Asset):
    """Monthly asset depending on a daily one."""

    partitioning: ClassVar[PartitionConfig | None] = il.TimePartitionConfig(
        column="date", granularity=il.TimeGranularity.MONTH
    )
    daily: FakeDaily = il.Relation("asset", "fake_daily")

    def data(self, daily: il.Upstream) -> Any:  # pragma: no cover
        return None


# -- Read-only upstream fixtures -----------------------------------------------


class FbLike(il.Source):
    """Ad platform source exposing a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """One campaign row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return [{"campaign_id": "fb-1"}]


class TtLike(il.Source):
    """Second ad platform source exposing a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """One campaign row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return [{"campaign_id": "tt-1"}]


class Matcher(il.Source):
    """Source whose asset fans in over every ``campaigns`` asset of the run."""

    class CampaignMatches(il.Asset):
        """One row per matched campaign."""

        campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True)

        def data(self, context: il.ExecutionContext, campaigns: list[il.Upstream]) -> Any:  # pragma: no cover
            return [{"matched": len(campaigns)}]


class ShopA(il.Source):
    """Shop source exposing an ``orders`` asset."""

    class Orders(il.Asset):
        """One order row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return [{"order_id": "a-1"}]


class ShopB(il.Source):
    """Second shop source exposing an ``orders`` asset."""

    class Orders(il.Asset):
        """One order row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return [{"order_id": "b-1"}]


class FinanceSingle(il.Source):
    """Source whose asset names a single ``orders`` upstream owned by any source."""

    class Revenue(il.Asset):
        """Revenue over one orders upstream."""

        orders: il.Asset | None = il.Relation("asset", "*.orders")

        def data(self, context: il.ExecutionContext, orders: il.Upstream) -> Any:  # pragma: no cover
            return [{"revenue": 1}]


class FakeAdsConnection(il.Connection):
    """Credentials an account source binds."""

    token: str = ""


class FakeAccount(il.Source):
    """Account source exposing ``campaigns``, bound to its connection."""

    connection: FakeAdsConnection

    class Campaigns(il.Asset):
        """One campaign row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


class FakeRollup(il.Source):
    """Source whose asset reads campaigns from any source, one shop's orders and a sibling."""

    class Base(il.Asset):
        """The sibling the rollup reads."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []

    class Totals(il.Asset):
        """Totals over every campaigns asset, the orders of ``shop_a`` and the sibling."""

        campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True, optional=True)
        orders: il.Asset | None = il.Relation("asset", "shop_a.orders", optional=True)
        base: il.Asset | None = il.Relation("asset", "base", optional=True)

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


class FbLikeStar(il.Source):
    """Star schema over the campaigns of every ``fb_like`` instance."""

    class DimCampaigns(il.Asset):
        """One row per campaign of every instance."""

        campaigns: list[il.Asset] = il.Relation("asset", "fb_like.campaigns", many=True, optional=True)

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []

    class FactCampaigns(il.Asset):
        """One row per campaign and day of every instance, over the same campaigns."""

        campaigns: list[il.Asset] = il.Relation("asset", "fb_like.campaigns", many=True, optional=True)

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


class FbLikeLatest(il.Source):
    """Source whose asset reads the campaigns of a single ``fb_like`` instance."""

    class LatestCampaigns(il.Asset):
        """The campaigns of one instance."""

        campaigns: il.Asset | None = il.Relation("asset", "fb_like.campaigns", optional=True)

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


# -- Larger topology fixtures --------------------------------------------------
# (mirroring the patterns from the previous framework)
# The source classes below must live at module level so that ``import_from_path``
# can resolve the ``"module.Source:asset"`` paths used during serialization
# round-trips.  Inline class definitions inside fixtures break that import
# because inner classes don't exist as module attributes.


_PART = ListPartitionConfig(column="date", values=("x",))


@il.source
class FakeComplexSource(il.Source):
    """Seven-asset source covering multiple parallelizable levels.

    Topology:
    - L0: a, b
    - L1: c(a), d(a)
    - L2: e(b, c), f(d)
    - L3: g(e, f)
    """

    @il.asset
    def a(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset
    def b(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset
    def c(self, a: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset
    def d(self, a: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset
    def e(self, b: il.Upstream, c: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset
    def f(self, d: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset
    def g(self, e: il.Upstream, f: il.Upstream) -> list[dict]:  # pragma: no cover
        return []


@il.source
class FakePartitionedSource(il.Source):
    """Same topology as :class:`FakeComplexSource` but every asset is partitioned."""

    @il.asset(partitioning=_PART)
    def a(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def b(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def c(self, a: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def d(self, a: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def e(self, b: il.Upstream, c: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def f(self, d: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def g(self, e: il.Upstream, f: il.Upstream) -> list[dict]:  # pragma: no cover
        return []


@il.source
class FakeMixedSource(il.Source):
    """Mix of non-partitioned roots and partitioned downstream assets.

    Only partitioned-depends-on-non-partitioned edges are present
    (the opposite direction is rejected by ``_check_partition_dependencies``).

    Topology:
    - L0: a, b                 (non-partitioned)
    - L1: c(a)                 (partitioned)
    - L2: e(b, c)              (partitioned)
    """

    @il.asset
    def a(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset
    def b(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def c(self, a: il.Upstream) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def e(self, b: il.Upstream, c: il.Upstream) -> list[dict]:  # pragma: no cover
        return []


@il.source
class FakeSourceOne(il.Source):
    """First source used in double-source DAG tests."""

    @il.asset(partitioning=_PART)
    def a(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def b(self) -> list[dict]:  # pragma: no cover
        return []


@il.source
class FakeSourceTwo(il.Source):
    """Second source used in double-source DAG tests."""

    @il.asset(partitioning=_PART)
    def a(self) -> list[dict]:  # pragma: no cover
        return []

    @il.asset(partitioning=_PART)
    def b(self) -> list[dict]:  # pragma: no cover
        return []


@pytest.fixture
def dag() -> il.DAG:
    """A DAG with multiple parallelizable levels.

    Returns:
        A seven-asset DAG built from :class:`FakeComplexSource`.
    """
    return il.DAG(FakeComplexSource())


@pytest.fixture
def dag_partitioned() -> il.DAG:
    """A fully partitioned version of the seven-asset DAG.

    Returns:
        A seven-asset DAG built from :class:`FakePartitionedSource`.
    """
    return il.DAG(FakePartitionedSource())


@pytest.fixture
def dag_mixed() -> il.DAG:
    """A DAG mixing non-partitioned and partitioned assets.

    Returns:
        A four-asset DAG built from :class:`FakeMixedSource`.
    """
    return il.DAG(FakeMixedSource())


@pytest.fixture
def double_source_dag() -> il.DAG:
    """A DAG built from two sources, each exposing its own ``a`` and ``b`` assets.

    Returns:
        A four-asset DAG spanning two independent sources.
    """
    return il.DAG(FakeSourceOne(), FakeSourceTwo())


# -- Construction --------------------------------------------------------------


class TestConstruction:
    def test_single_asset_instance(self):
        asset = FakeAsset()
        dag = DAG(asset)
        assert dag.operations == [asset]
        assert dag.operation_map == {asset.id: asset}

    def test_multiple_asset_instances(self):
        a = FakeAsset()
        b = FakeOtherAsset()
        dag = DAG(a, b)
        assert len(dag.operations) == 2
        assert set(dag.operation_map) == {a.id, b.id}

    def test_accepts_asset_class_and_instantiates_it(self):
        dag = DAG(FakeAsset)
        assert len(dag.operations) == 1
        assert isinstance(dag.operations[0], FakeAsset)

    def test_accepts_source_instance_and_flattens_its_assets(self):
        source = FakeSource()
        dag = DAG(source)
        assert len(dag.operations) == len(source.operations())
        assert {type(a).key for a in dag.operations} == {"fake_first", "fake_second"}

    def test_accepts_source_class_and_flattens_its_assets(self):
        dag = DAG(FakeSource)
        assert len(dag.operations) == 2

    def test_accepts_mixed_assets_and_sources(self):
        standalone = FakeAsset()
        source = FakeSource()
        dag = DAG(standalone, source)
        assert len(dag.operations) == 1 + len(source.operations())

    def test_complex_dag_has_all_assets(self, dag: il.DAG):
        assert len(dag.operations) == 7
        assert {type(asset).key for asset in dag.operations} == {"a", "b", "c", "d", "e", "f", "g"}

    def test_double_source_dag_flattens_both_sources(self, double_source_dag: il.DAG):
        assert len(double_source_dag.operations) == 4
        keys = [type(asset).key for asset in double_source_dag.operations]
        assert keys.count("a") == 2
        assert keys.count("b") == 2

    def test_empty_input_raises(self):
        with pytest.raises(DAGError):
            DAG()

    def test_invalid_item_type_raises(self):
        with pytest.raises(DAGError):
            DAG("not an asset")  # ty: ignore[invalid-argument-type]

    def test_duplicate_ids_raise(self):
        a = FakeAsset(id="same")
        b = FakeOtherAsset(id="same")
        with pytest.raises(DAGError):
            DAG(a, b)


# -- Graph structure -----------------------------------------------------------


class TestGraph:
    def test_asset_map_keyed_by_id(self):
        a = FakeAsset()
        b = FakeOtherAsset()
        dag = DAG(a, b)
        assert dag.operation_map[a.id] is a
        assert dag.operation_map[b.id] is b

    def test_successors_initialized_empty_for_all_assets(self):
        a = FakeAsset()
        b = FakeOtherAsset()
        dag = DAG(a, b)
        assert dag.successors[a.id] == []
        assert dag.successors[b.id] == []

    def test_predecessors_wired_from_deps(self):
        upstream = FakeAsset()
        downstream = FakeOtherAsset(feed=upstream)
        dag = DAG(upstream, downstream)
        assert dag.predecessors[downstream.id] == [upstream.id]
        assert dag.successors[upstream.id] == [downstream.id]

    def test_complex_dag_predecessors_match_topology(self, dag: il.DAG):
        by_key = {type(asset).key: asset for asset in dag.operations}

        # L0 roots
        assert dag.predecessors[by_key["a"].id] == []
        assert dag.predecessors[by_key["b"].id] == []

        # L1
        assert dag.predecessors[by_key["c"].id] == [by_key["a"].id]
        assert dag.predecessors[by_key["d"].id] == [by_key["a"].id]

        # L2
        assert set(dag.predecessors[by_key["e"].id]) == {by_key["b"].id, by_key["c"].id}
        assert dag.predecessors[by_key["f"].id] == [by_key["d"].id]

        # L3
        assert set(dag.predecessors[by_key["g"].id]) == {by_key["e"].id, by_key["f"].id}

    def test_complex_dag_successors_match_topology(self, dag: il.DAG):
        by_key = {type(asset).key: asset for asset in dag.operations}

        assert set(dag.successors[by_key["a"].id]) == {by_key["c"].id, by_key["d"].id}
        assert dag.successors[by_key["b"].id] == [by_key["e"].id]
        assert dag.successors[by_key["c"].id] == [by_key["e"].id]
        assert dag.successors[by_key["d"].id] == [by_key["f"].id]
        assert dag.successors[by_key["e"].id] == [by_key["g"].id]
        assert dag.successors[by_key["f"].id] == [by_key["g"].id]
        assert dag.successors[by_key["g"].id] == []

    def test_non_enabled_asset_skipped_from_predecessors(self):
        # Non-enabled assets are parents, not roots, so their predecessors
        # are not computed (they don't need to execute).
        upstream = FakeAsset(enabled=False)
        downstream = FakeOtherAsset(feed=upstream)
        dag = DAG(upstream, downstream)
        assert upstream.id not in dag.predecessors
        assert dag.predecessors[downstream.id] == [upstream.id]

    def test_a_bound_upstream_outside_the_dag_joins_read_only(self):
        upstream = FakeAsset()
        downstream = FakeAssetRequiringFake(feed=upstream)
        dag = DAG(downstream)
        assert dag.operation_map[upstream.id].enabled is False
        assert dag.predecessors[downstream.id] == [upstream.id]

    def test_an_optional_bound_upstream_outside_the_dag_joins_read_only_too(self):
        upstream = FakeAsset()
        asset = FakeAssetOptionallyRequiringFake(feed=upstream)
        dag = DAG(asset)
        assert dag.operation_map[upstream.id].enabled is False
        assert dag.predecessors[asset.id] == [upstream.id]


# -- Validation ----------------------------------------------------------------


class TestValidation:
    def test_valid_requires_contract_passes(self):
        upstream = FakeAsset()
        downstream = FakeAssetRequiringFake(feed=upstream)
        DAG(upstream, downstream)  # no raise

    def test_circular_dependency_raises(self):
        a = FakeAsset(id="aaaaaaaa")
        b = FakeOtherAsset(id="bbbbbbbb")
        a.feed = b
        b.feed = a
        with pytest.raises(CircularDependencyError):
            DAG(a, b)

    def test_non_partitioned_depending_on_partitioned_raises(self):
        upstream = FakePartitionedAsset()
        downstream = FakeAsset(feed=upstream)
        with pytest.raises(DAGError):
            DAG(upstream, downstream)

    def test_an_asset_reading_no_upstream_data_may_depend_on_a_partitioned_one(self):
        upstream = FakePartitionedAsset()
        downstream = FakeDefinitionAsset(feed=upstream)
        dag = DAG(upstream, downstream)
        assert dag.get_predecessors(downstream.id) == [upstream.id]

    def test_partitioned_depending_on_non_partitioned_is_allowed(self, dag_mixed: il.DAG):
        # ``dag_mixed`` fixture already built the DAG without error; presence
        # of all four assets proves construction + validation passed.
        assert len(dag_mixed.operations) == 4


class TestGranularityAcrossEdges:
    def test_mixed_granularity_raises_even_for_read_only_upstreams(self):
        daily = FakeDaily(enabled=False)
        monthly = FakeMonthly(daily=daily)
        with pytest.raises(DAGError, match="accept different windows"):
            DAG(daily, monthly)

    def test_equal_granularity_passes(self):
        upstream = FakeDaily()
        downstream = FakeDaily(feed=upstream)
        DAG(upstream, downstream)  # no raise

    def test_a_list_upstream_of_a_time_dependent_is_rejected(self):
        class Regions(il.Asset):
            partitioning = il.ListPartitionConfig(column="region", values=("eu",))

        class DailyOverRegions(il.Asset):
            partitioning = il.TimePartitionConfig(column="date")
            regions: Regions = il.Relation("asset", "regions")

            def data(self, regions: il.Upstream) -> Any:  # pragma: no cover
                return None

        regions = Regions()
        with pytest.raises(DAGError, match="accept different windows"):
            DAG(regions, DailyOverRegions(regions=regions))


class TestSnapshotEdges:
    """A snapshot feeds views and same-granularity snapshots, never an asset partitioned on the run's window."""

    @staticmethod
    def _reader(partitioning: PartitionConfig | None, reads: bool = True) -> type[il.Asset]:
        class Reader(il.Asset):
            compute = il.Python() if reads else None
            storage = il.Table() if reads else il.External()
            entities: FakeSnapshot = il.Relation("asset", "fake_snapshot")

            def data(self, entities: il.Upstream) -> Any:  # pragma: no cover
                return None

        Reader.partitioning = partitioning
        return Reader

    def test_a_snapshot_of_the_same_granularity_reads_it(self):
        snapshot = FakeSnapshot()
        reader = self._reader(il.SnapshotPartitionConfig(column="date"))()
        reader.bind("entities", snapshot)
        DAG(snapshot, reader)

    def test_a_view_over_a_snapshot_is_allowed(self):
        snapshot = FakeSnapshot()
        reader = self._reader(None, reads=False)()
        reader.bind("entities", snapshot)
        DAG(snapshot, reader)

    @pytest.mark.parametrize(
        "partitioning",
        [
            il.TimePartitionConfig(column="date"),
            il.SnapshotPartitionConfig(column="date", granularity=il.TimeGranularity.MONTH),
        ],
    )
    def test_an_asset_partitioned_another_way_cannot_read_it(self, partitioning: PartitionConfig):
        snapshot = FakeSnapshot()
        reader = self._reader(partitioning)()
        reader.bind("entities", snapshot)
        with pytest.raises(DAGError, match="accept different windows"):
            DAG(snapshot, reader)

    def test_a_run_of_any_window_is_valid_for_a_snapshot(self):
        DAG(FakeSnapshot()).check_window(il.TimePartition(dt.date(2026, 1, 1), il.TimeGranularity.MONTH).window)
        DAG(FakeSnapshot()).check_window(None)


class TestDeclaredResolution:
    def test_qualified_key_resolves_to_the_single_match(self):
        shop, finance = FakeShop(), FakeFinance()
        dag = DAG(shop, finance)
        assert finance.revenue.bound("orders") is shop.orders
        assert dag.predecessors[finance.revenue.id] == [shop.orders.id]

    def test_qualified_key_with_two_matches_is_ambiguous(self):
        shop_one, shop_two, finance = FakeShop(), FakeShop(), FakeFinance()
        with pytest.raises(DAGError, match="matches 2 assets"):
            DAG(shop_one, shop_two, finance)

    def test_unbound_slot_fails_at_build(self):
        finance = FakeFinance()
        with pytest.raises(ConfigError, match="unbound"):
            DAG(finance)

    def test_unbound_slot_is_ignored_on_read_only_nodes(self):
        finance = FakeFinance()(enabled=False)
        DAG(finance)  # no raise

    def test_many_slot_binds_every_match(self):
        a, b, matcher = FakeProviderA(), FakeProviderB(), FakeMatcher()
        dag = DAG(a, b, matcher)
        assert {leg.id for leg in matcher.campaigns} == {a.campaigns.id, b.campaigns.id}
        assert set(dag.predecessors[matcher.id]) == {a.campaigns.id, b.campaigns.id}
        assert [op.key for op in dag.topological_generations()[-1]] == ["fake_matcher"]

    def test_a_many_relation_binds_in_collection_order(self):
        fb1, tt, fb2, rollup = FbLike(), TtLike(), FbLike(), FakeRollup()
        dag = DAG(fb1, tt, fb2, rollup)
        campaigns = [fb1.campaigns.id, tt.campaigns.id, fb2.campaigns.id]
        assert rollup.totals.bound_ids("campaigns") == campaigns
        assert [upstream for upstream in dag.predecessors[rollup.totals.id] if upstream in campaigns] == campaigns

    def test_many_slot_without_match_fails_unless_optional(self):
        with pytest.raises(ConfigError, match="unbound"):
            DAG(FakeMatcher())

    def test_many_slot_keeps_explicit_bindings(self):
        a, b = FakeProviderA(), FakeProviderB()
        matcher = FakeMatcher(campaigns=[a.campaigns])
        dag = DAG(a, b, matcher)
        assert dag.predecessors[matcher.id] == [a.campaigns.id]

    def test_identities_are_computed_once_per_asset(self, monkeypatch: pytest.MonkeyPatch):
        calls: list[Any] = []
        original = il.ComponentIdentity.of

        def counted(cls: type, component: Any) -> il.ComponentIdentity:
            calls.append(component)
            return original(component)

        monkeypatch.setattr(il.ComponentIdentity, "of", classmethod(counted))
        DAG(*(FakeShop() for _ in range(40)))
        assert len(calls) <= 2 * 40

    def test_bare_key_resolves_within_the_source_instance(self):
        one, two = FakePairSource(), FakePairSource()
        one.second.unbind("first", one.first)  # simulate a sibling binding lost before build
        dag = DAG(one, two)
        assert one.second.bound("first") is one.first
        assert dag.predecessors[one.second.id] == [one.first.id]


# -- Read-only upstreams -------------------------------------------------------


class TestUpstreamSources:
    def test_a_sources_upstream_sources_narrow_its_assets_automatic_relations(self) -> None:
        a, b = FbLike(), TtLike()
        rollup = FakeRollup()
        rollup.bind(il.UPSTREAM, a)
        DAG(a, b, rollup)
        assert rollup.totals.bound("campaigns") == [a.campaigns]

    def test_an_assets_own_upstream_sources_replace_its_sources(self) -> None:
        a, b = FbLike(), TtLike()
        rollup = FakeRollup()
        rollup.bind(il.UPSTREAM, a)
        rollup.totals.bind(il.UPSTREAM, b)
        DAG(a, b, rollup)
        assert rollup.totals.bound("campaigns") == [b.campaigns]

    def test_upstream_sources_naming_none_of_a_relations_sources_read_nothing(self) -> None:
        a, shop = FbLike(), ShopA()
        rollup = FakeRollup()
        rollup.bind(il.UPSTREAM, a)
        DAG(a, shop, rollup)
        assert rollup.totals.bound("orders") is None

    def test_upstream_sources_never_narrow_siblings(self) -> None:
        a = FbLike()
        rollup = FakeRollup()
        rollup.bind(il.UPSTREAM, a)
        DAG(a, rollup)
        assert rollup.totals.bound("base") is rollup.base

    def test_without_upstream_sources_automatic_relations_match_the_whole_dag(self) -> None:
        a, b = FbLike(), TtLike()
        rollup = FakeRollup()
        DAG(a, b, rollup)
        assert {asset.id for asset in rollup.totals.bound("campaigns")} == {a.campaigns.id, b.campaigns.id}

    def test_unbinding_every_upstream_source_matches_the_whole_dag_again(self) -> None:
        a, b = FbLike(), TtLike()
        rollup = FakeRollup()
        rollup.bind(il.UPSTREAM, a)
        rollup.unbind(il.UPSTREAM, a)
        DAG(a, b, rollup)
        assert {asset.id for asset in rollup.totals.bound("campaigns")} == {a.campaigns.id, b.campaigns.id}


class TestUpstreamSourceSpecs:
    @staticmethod
    def _specs_of(document: Any, component_id: str) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        if isinstance(document, dict):
            if document.get("id") == component_id and "path" in document:
                found.append(document)
            for value in document.values():
                found.extend(TestUpstreamSourceSpecs._specs_of(value, component_id))
        elif isinstance(document, list):
            for value in document:
                found.extend(TestUpstreamSourceSpecs._specs_of(value, component_id))
        return found

    @staticmethod
    def _totals(dag: DAG) -> il.Asset:
        totals = next(operation for operation in dag.operations if operation.key == "totals")
        assert isinstance(totals, il.Asset)
        return totals

    def test_an_upstream_source_in_the_graph_is_written_once(self) -> None:
        a, b = FbLike(), TtLike()
        rollup = FakeRollup()
        rollup.bind(il.UPSTREAM, a)
        document = DAG(rollup, a, b).to_spec().model_dump(mode="json")

        assert len(self._specs_of(document, a.id)) == 1
        totals = self._totals(DAG.from_spec(DAGSpec.model_validate(document)))
        campaigns, source = totals.bound("campaigns"), totals.source
        assert source is not None and source.bound_ids(il.UPSTREAM) == [a.id]
        assert isinstance(campaigns, list) and [asset.id for asset in campaigns] == [a.campaigns.id]

    def test_an_upstream_source_outside_the_graph_is_written_without_its_relations_or_assets(self) -> None:
        upstream = FakeAccount(connection=FakeAdsConnection(token="secret"))
        b = TtLike()
        rollup = FakeRollup()
        rollup.bind(il.UPSTREAM, upstream)
        document = DAG(b, rollup).to_spec().model_dump(mode="json")

        (written,) = self._specs_of(document, upstream.id)
        assert "connection" not in (written.get("init") or {}) and "assets" not in (written.get("init") or {})
        assert "secret" not in str(document)
        totals = self._totals(DAG.from_spec(DAGSpec.model_validate(document)))
        source = totals.source
        assert source is not None and source.bound_ids(il.UPSTREAM) == [upstream.id]
        assert totals.bound("campaigns") == []


class TestReadOnlyUpstreams:
    def test_bound_upstream_outside_workloads_joins_read_only(self):
        fb, matcher = FbLike(), Matcher()
        matcher.campaign_matches.bind("campaigns", fb.campaigns)
        dag = DAG(matcher)

        node = dag.operation_map[fb.campaigns.id]
        assert node.enabled is False
        assert node is not fb.campaigns
        assert node.parent is fb
        assert dag.get_predecessors(matcher.campaign_matches.id) == [fb.campaigns.id]

    def test_unbound_wildcard_binds_every_candidate_in_dag(self):
        fb, tt, matcher = FbLike(), TtLike(), Matcher()
        dag = DAG(fb, tt, matcher)
        assert set(dag.get_predecessors(matcher.campaign_matches.id)) == {fb.campaigns.id, tt.campaigns.id}

    def test_single_with_two_candidates_is_an_error(self):
        with pytest.raises(DAGError, match="explicitly"):
            DAG(ShopA(), ShopB(), FinanceSingle())

    def test_required_unbound_after_resolution_fails(self):
        with pytest.raises(ConfigError, match="unbound"):
            DAG(FinanceSingle())


class TestCollection:
    def test_a_dag_without_a_collection_matches_its_nodes_only(self) -> None:
        star = FbLikeStar()
        dag = DAG(star)
        assert star.dim_campaigns.bound_ids("campaigns") == []
        assert star.fact_campaigns.bound_ids("campaigns") == []
        assert {operation.id for operation in dag.operations} == {star.dim_campaigns.id, star.fact_campaigns.id}

    def test_a_dag_matches_its_nodes_first_then_its_collection(self) -> None:
        fb1, fb2, star = FbLike(), FbLike(), FbLikeStar()
        dag = DAG(star, collection=il.Collection(fb1, fb2))
        assert star.dim_campaigns.bound_ids("campaigns") == [fb1.campaigns.id, fb2.campaigns.id]
        assert dag.operation_map[fb1.campaigns.id].enabled is False
        assert dag.operation_map[fb2.campaigns.id].enabled is False
        assert dag.get_predecessors(star.dim_campaigns.id) == [fb1.campaigns.id, fb2.campaigns.id]

    def test_a_node_comes_before_the_collection_whatever_the_collection_order(self) -> None:
        fb1, fb2, star = FbLike(), FbLike(), FbLikeStar()
        dag = DAG(star, fb2, collection=il.Collection(fb1, fb2))
        assert star.dim_campaigns.bound_ids("campaigns") == [fb2.campaigns.id, fb1.campaigns.id]
        assert dag.operation_map[fb2.campaigns.id] is fb2.campaigns
        assert dag.operation_map[fb1.campaigns.id].enabled is False
        assert dag.get_predecessors(star.dim_campaigns.id) == [fb2.campaigns.id, fb1.campaigns.id]

    def test_a_node_the_collection_also_holds_counts_once(self) -> None:
        fb1, fb2, star, latest = FbLike(), FbLike(), FbLikeStar(), FbLikeLatest()
        lazy = LazyCollection(fb1, fb2)
        dag = DAG(star, fb1, collection=lazy)
        bound = star.dim_campaigns.bound("campaigns")
        assert isinstance(bound, list) and [asset.id for asset in bound] == [fb1.campaigns.id, fb2.campaigns.id]
        assert bound[0] is fb1.campaigns
        assert dag.operation_map[fb1.campaigns.id] is fb1.campaigns
        assert all(fb1.campaigns.id not in load for load in lazy.loads)

        DAG(latest, fb1, collection=LazyCollection(fb1))
        assert latest.latest_campaigns.bound("campaigns") is fb1.campaigns

    def test_a_dag_binds_each_collection_match_once(self) -> None:
        fb1, fb2, star = FbLike(), FbLike(), FbLikeStar()
        lazy = LazyCollection(fb1, fb2)
        DAG(star, collection=lazy)
        dimension, fact = star.dim_campaigns.bound("campaigns"), star.fact_campaigns.bound("campaigns")
        assert isinstance(dimension, list) and isinstance(fact, list)
        assert [asset.id for asset in dimension] == [fb1.campaigns.id, fb2.campaigns.id]
        assert all(read is other for read, other in zip(dimension, fact, strict=True))
        assert lazy.loads
        assert all(len(load) == len(set(load)) for load in lazy.loads)

    def test_disabled_nodes_bind_nothing(self) -> None:
        fb1, fb2, star = FbLike(), FbLike(), FbLikeStar(enabled=False)
        lazy = LazyCollection(fb1, fb2)
        DAG(star, collection=lazy)
        assert star.dim_campaigns.bound_ids("campaigns") == []
        assert star.fact_campaigns.bound_ids("campaigns") == []
        assert lazy.loads == []

    @pytest.mark.parametrize("collection_class", [il.Collection, LazyCollection])
    def test_a_single_valued_relation_with_two_collection_matches_is_a_dag_error(
        self, collection_class: type[il.Collection]
    ) -> None:
        fb1, fb2 = FbLike(), FbLike()
        with pytest.raises(DAGError, match="matches 2 assets") as raised:
            DAG(FbLikeLatest(), collection=collection_class(fb1, fb2))
        assert f"fb_like.campaigns#{fb1.campaigns.id[:8]}" in str(raised.value)
        assert f"fb_like.campaigns#{fb2.campaigns.id[:8]}" in str(raised.value)

    def test_from_spec_hands_its_collection_to_the_dag(self) -> None:
        fb1, star = FbLike(), FbLikeStar()
        dag = DAG.from_spec(DAG(star).to_spec(), collection=il.Collection(fb1))
        node = dag.operation_map[fb1.campaigns.id]
        assert node.enabled is False
        assert dag.get_predecessors(star.dim_campaigns.id) == [fb1.campaigns.id]

    def test_from_spec_file_hands_its_collection_to_the_dag(self, tmp_path: Path) -> None:
        import yaml

        fb1, star = FbLike(), FbLikeStar()
        file = tmp_path / "star.yaml"
        items = DAG(star).to_spec().items
        file.write_text(yaml.safe_dump_all([item.model_dump(mode="json", exclude_none=True) for item in items]))
        dag = DAG.from_spec_file(file, collection=il.Collection(fb1))
        node = dag.operation_map[fb1.campaigns.id]
        assert node.enabled is False
        assert dag.get_predecessors(star.dim_campaigns.id) == [fb1.campaigns.id]


# -- Traversal -----------------------------------------------------------------


class TestTraversal:
    def test_topological_generations_single_asset(self):
        asset = FakeAsset()
        dag = DAG(asset)
        levels = dag.topological_generations()
        assert levels == [[asset]]

    def test_topological_generations_linear_chain(self):
        a = FakeAsset()
        b = FakeOtherAsset(feed=a)
        c = FakeThirdAsset(feed=b)
        dag = DAG(a, b, c)
        levels = dag.topological_generations()
        assert len(levels) == 3
        assert levels[0] == [a]
        assert levels[1] == [b]
        assert levels[2] == [c]

    def test_topological_generations_parallel_branches(self):
        a = FakeAsset()
        b = FakeOtherAsset(feed=a)
        c = FakeThirdAsset(feed=a)
        dag = DAG(a, b, c)
        levels = dag.topological_generations()
        assert levels[0] == [a]
        assert {asset.id for asset in levels[1]} == {b.id, c.id}

    def test_topological_generations_complex_dag(self, dag: il.DAG):
        levels = dag.topological_generations()
        keys_by_level = [{type(asset).key for asset in level} for level in levels]
        assert keys_by_level == [
            {"a", "b"},
            {"c", "d"},
            {"e", "f"},
            {"g"},
        ]

    def test_topological_generations_partitioned_dag(self, dag_partitioned: il.DAG):
        # Same topology as the non-partitioned version.
        levels = dag_partitioned.topological_generations()
        keys_by_level = [{type(asset).key for asset in level} for level in levels]
        assert keys_by_level == [
            {"a", "b"},
            {"c", "d"},
            {"e", "f"},
            {"g"},
        ]

    def test_topological_generations_mixed_dag(self, dag_mixed: il.DAG):
        levels = dag_mixed.topological_generations()
        keys_by_level = [{type(asset).key for asset in level} for level in levels]
        assert keys_by_level == [{"a", "b"}, {"c"}, {"e"}]

    def test_topological_generations_double_source_dag(self, double_source_dag: il.DAG):
        # All four assets are leaves (no inter-source deps) → one level.
        levels = double_source_dag.topological_generations()
        assert len(levels) == 1
        assert len(levels[0]) == 4

    def test_topological_generations_skips_non_enabled_parent(self):
        # Mini-DAG shape: a skipped parent upstream of a live target. The
        # parent's edge counts as satisfied, and only the target appears.
        a = FakeAsset()
        b = FakeOtherAsset(feed=a)
        dag = DAG(a(enabled=False), b)
        levels = dag.topological_generations()
        assert [[asset.id for asset in level] for level in levels] == [[b.id]]

    def test_topological_generations_on_mini_dag(self):
        a = FakeAsset()
        b = FakeOtherAsset(feed=a)
        mini = DAG(a, b).mini_dag(b.id)
        levels = mini.topological_generations()
        assert [[asset.id for asset in level] for level in levels] == [[b.id]]

    def test_get_predecessors_returns_upstream_ids(self):
        upstream = FakeAsset()
        downstream = FakeOtherAsset(feed=upstream)
        dag = DAG(upstream, downstream)
        assert dag.get_predecessors(downstream.id) == [upstream.id]

    def test_get_predecessors_raises_for_unknown_id(self):
        dag = DAG(FakeAsset())
        with pytest.raises(AssetNotFoundError):
            dag.get_predecessors("nonexistent")

    def test_get_successors_returns_downstream_ids(self):
        upstream = FakeAsset()
        downstream = FakeOtherAsset(feed=upstream)
        dag = DAG(upstream, downstream)
        assert dag.get_successors(upstream.id) == [downstream.id]

    def test_get_successors_raises_for_unknown_id(self):
        dag = DAG(FakeAsset())
        with pytest.raises(AssetNotFoundError):
            dag.get_successors("nonexistent")


# -- Mini DAG subgraph ---------------------------------------------------------


class TestMiniDag:
    def test_mini_dag_contains_target_and_parents(self):
        a = FakeAsset()
        b = FakeOtherAsset(feed=a)
        dag = DAG(a, b)
        mini = dag.mini_dag(b.id)

        assert len(mini.operations) == 2
        keys = {type(asset).key for asset in mini.operations}
        assert keys == {"fake_asset", "fake_other_asset"}

    def test_mini_dag_marks_parents_non_enabled(self):
        a = FakeAsset()
        b = FakeOtherAsset(feed=a)
        dag = DAG(a, b)
        mini = dag.mini_dag(b.id)

        target = next(asset for asset in mini.operations if type(asset).key == "fake_other_asset")
        parent = next(asset for asset in mini.operations if type(asset).key == "fake_asset")
        assert target.enabled is True
        assert parent.enabled is False

    def test_mini_dag_for_root_asset_has_no_parents(self):
        a = FakeAsset()
        dag = DAG(a)
        mini = dag.mini_dag(a.id)
        assert len(mini.operations) == 1
        assert mini.operations[0].enabled is True

    def test_mini_dag_raises_for_unknown_id(self):
        dag = DAG(FakeAsset())
        with pytest.raises(AssetNotFoundError):
            dag.mini_dag("nonexistent")

    def test_mini_dag_for_deep_target_in_complex_dag(self, dag: il.DAG):
        by_key = {type(asset).key: asset for asset in dag.operations}

        mini = dag.mini_dag(by_key["e"].id)
        # ``e`` has direct parents ``b`` and ``c`` only; ``mini_dag`` is shallow.
        assert {type(asset).key for asset in mini.operations} == {"b", "c", "e"}

        target = next(asset for asset in mini.operations if type(asset).key == "e")
        assert target.enabled is True
        for asset in mini.operations:
            if type(asset).key != "e":
                assert asset.enabled is False


# -- Serialization round-trip --------------------------------------------------


class TestSerialization:
    def test_to_spec_returns_dag_spec(self):
        dag = DAG(FakeAsset())
        assert isinstance(dag.to_spec(), DAGSpec)

    def test_spec_captures_one_entry_per_standalone_asset(self):
        dag = DAG(FakeAsset(), FakeOtherAsset())
        spec = dag.to_spec()
        assert len(spec.items) == 2

    def test_spec_items_are_component_specs(self):
        dag = DAG(FakeAsset(), FakeOtherAsset())
        spec = dag.to_spec()
        for entry in spec.items:
            assert isinstance(entry, Spec)

    def test_plain_roundtrip_preserves_asset_classes(self):
        dag = DAG(FakeAsset(), FakeOtherAsset())
        restored = DAG.from_spec(dag.to_spec())
        assert len(restored.operations) == 2
        assert {type(asset).__name__ for asset in restored.operations} == {"FakeAsset", "FakeOtherAsset"}

    def test_roundtrip_preserves_instance_ids(self):
        a = FakeAsset()
        b = FakeOtherAsset()
        dag = DAG(a, b)
        restored = DAG.from_spec(dag.to_spec())
        assert {asset.id for asset in restored.operations} == {a.id, b.id}

    def test_roundtrip_preserves_predecessor_wiring(self):
        upstream = FakeAsset()
        downstream = FakeOtherAsset(feed=upstream)
        dag = DAG(upstream, downstream)
        restored = DAG.from_spec(dag.to_spec())

        # Instance ids survive the round-trip, so predecessor wiring matches exactly.
        assert restored.predecessors[downstream.id] == [upstream.id]
        assert restored.successors[upstream.id] == [downstream.id]

    def test_roundtrip_complex_dag_preserves_topology(self, dag: il.DAG):
        restored = DAG.from_spec(dag.to_spec())

        assert len(restored.operations) == len(dag.operations)
        assert restored.topological_generations() != []

        # Every original predecessor edge survives.
        for asset_id, preds in dag.predecessors.items():
            assert sorted(restored.predecessors[asset_id]) == sorted(preds)
        for asset_id, succs in dag.successors.items():
            assert sorted(restored.successors[asset_id]) == sorted(succs)

    def test_roundtrip_via_json_string(self):
        upstream = FakeAsset()
        downstream = FakeOtherAsset(feed=upstream)
        dag = DAG(upstream, downstream)

        json_str = dag.to_spec().model_dump_json()
        reloaded = DAGSpec.model_validate_json(json_str).reconstruct()

        assert len(reloaded.operations) == 2
        downstream_restored = next(a for a in reloaded.operations if type(a).key == "fake_other_asset")
        upstream_restored = next(a for a in reloaded.operations if type(a).key == "fake_asset")
        assert downstream_restored.bound("feed") is upstream_restored

    def test_roundtrip_preserves_source_owned_assets(self):
        dag = DAG(FakeSource())
        restored = DAG.from_spec(dag.to_spec())
        assert len(restored.operations) == len(dag.operations)
        assert {type(a).key for a in restored.operations} == {type(a).key for a in dag.operations}

    def test_roundtrip_preserves_mini_dag_shape(self):
        a = FakeAsset()
        b = FakeOtherAsset(feed=a)
        dag = DAG(a, b)
        mini = dag.mini_dag(b.id)

        restored = DAG.from_spec(mini.to_spec())
        assert len(restored.operations) == 2
        restored_flags = [asset.enabled for asset in restored.operations]
        assert restored_flags == [asset.enabled for asset in mini.operations]

    def test_roundtrip_source_mini_dag_preserves_enabled(self):
        """Mini-DAG from a source: only the target asset is enabled."""
        source = FakeSource()
        dag = DAG(source)
        by_key = {type(a).key: a for a in dag.operations}
        # fake_second depends on fake_first; mini_dag for fake_second
        # should mark fake_first as disabled.
        mini = dag.mini_dag(by_key["fake_second"].id)

        restored = DAG.from_spec(mini.to_spec())
        restored_by_key = {type(a).key: a for a in restored.operations}

        assert len(restored.operations) == 2
        assert restored_by_key["fake_second"].enabled is True
        assert restored_by_key["fake_first"].enabled is False

    def test_roundtrip_source_mini_dag_excludes_unrelated_assets(self):
        """Mini-DAG from a source should not include assets that aren't in the subgraph."""
        dag = DAG(FakeComplexSource())
        by_key = {type(a).key: a for a in dag.operations}
        # ``c`` depends on ``a`` only, so the mini-DAG should have ``a`` and ``c``,
        # NOT ``b``, ``d``, ``e``, ``f``, ``g``.
        mini = dag.mini_dag(by_key["c"].id)

        restored = DAG.from_spec(mini.to_spec())
        restored_keys = {type(a).key for a in restored.operations}

        assert restored_keys == {"a", "c"}
        for asset in restored.operations:
            if type(asset).key == "c":
                assert asset.enabled is True
            else:
                assert asset.enabled is False

    def test_roundtrip_source_mini_dag_only_one_enabled(self, dag: il.DAG):
        """Every mini-DAG round-trip should have exactly one enabled asset."""
        for asset in dag.operations:
            mini = dag.mini_dag(asset.id)
            restored = DAG.from_spec(mini.to_spec())
            enabled = [a for a in restored.operations if a.enabled]
            assert len(enabled) == 1, (
                f"mini_dag for '{type(asset).key}' has {len(enabled)} enabled assets after round-trip, expected 1"
            )
            assert type(enabled[0]).key == type(asset).key


class TestDAGSpec:
    """The document shape: one item per root, plus one per parent of a read-only upstream."""

    def test_one_item_per_root_and_one_per_read_only_parent(self):
        fb = FbLike()
        matcher = Matcher()
        matcher.campaign_matches.bind("campaigns", fb.campaigns)

        spec = DAG(matcher).to_spec()
        assert len(spec.items) == 2
        fb_item = next(item for item in spec.items if item.id == fb.id)
        assert fb_item.init is not None
        assert set(fb_item.init["assets"]) == {"campaigns"}
        assert fb_item.init["assets"]["campaigns"]["enabled"] is False

    def test_round_trip_preserves_operation_map_and_enabled_flags(self):
        fb = FbLike()
        matcher = Matcher()
        matcher.campaign_matches.bind("campaigns", fb.campaigns)
        dag = il.DAG(matcher)

        rebuilt = il.DAG.from_spec(dag.to_spec())

        assert set(rebuilt.operation_map) == set(dag.operation_map)
        for operation_id, operation in dag.operation_map.items():
            assert rebuilt.operation_map[operation_id].enabled == operation.enabled
        assert rebuilt.operation_map[matcher.campaign_matches.id].enabled is True
        assert rebuilt.operation_map[fb.campaigns.id].enabled is False
        # FbLike's own other assets, if it had any, would come along under the
        # same read-only source item; the map staying the same size rules that out.
        other_fb_assets = {asset.id for asset in fb.assets if asset.id != fb.campaigns.id}
        assert not other_fb_assets & set(rebuilt.operation_map)

    def test_a_cross_source_upstream_is_a_reference(self):
        shop = ShopA()
        finance = FinanceSingle()
        spec = DAG(shop, finance).to_spec()

        finance_item = next(item for item in spec.items if item.id == finance.id)
        assert finance_item.init is not None
        assert finance_item.init["assets"]["revenue"]["orders"] == {"ref": shop.orders.id}

    def test_round_trip_from_a_multi_document_file(self, tmp_path):
        import yaml

        shop = ShopA()
        finance = FinanceSingle()
        original = DAG(shop, finance)
        file = tmp_path / "dag.yaml"
        file.write_text(
            yaml.safe_dump_all(
                [item.model_dump(mode="json", exclude_defaults=True) for item in original.to_spec().items]
            )
        )

        rebuilt = DAG.from_spec_file(file)
        assert set(rebuilt.operation_map) == set(original.operation_map)
        revenue = rebuilt.operation_map[finance.revenue.id]
        assert cast("il.Component", revenue.bound("orders")).id == shop.orders.id
        assert revenue.bound("orders") is rebuilt.operation_map[shop.orders.id]


class TestMaterialize:
    """DAG materialization through the default engine."""

    def test_materialize_is_callable_directly_from_sync_code(self):
        # The manual script/REPL/notebook path: materialize() drives the
        # async engine on the bridge loop, no asyncio.run required.
        @il.asset
        def users() -> list[dict[str, Any]]:
            return [{"id": 1}]

        result = DAG(users()).materialize()
        assert result.status is ExecutionStatus.COMPLETED

    async def test_materialize_async_is_awaitable(self):
        @il.asset
        def users() -> list[dict[str, Any]]:
            return [{"id": 1}]

        result = await DAG(users()).materialize_async()
        assert result.status is ExecutionStatus.COMPLETED


class TestFromSpec:
    """Spec reconstruction passes the catalog through to items."""

    def test_from_spec_passes_the_catalog(self):
        catalog = il.Catalog.from_assets([FakeAsset])
        spec = DAGSpec(items=[Spec(key="fake_asset")])
        dag = DAG.from_spec(spec, catalog)
        assert [type(a).key for a in dag.operations] == ["fake_asset"]


class TestFromSpecFile:
    """DAG compilation from a runnable component spec document."""

    def test_job_spec_compiles(self, tmp_path):
        import yaml

        job = il.Job(targets=[FakeAsset()])
        file = tmp_path / "job.yaml"
        file.write_text(yaml.safe_dump(job.to_spec().model_dump(mode="json", exclude_none=True)))

        dag = il.DAG.from_spec_file(file)
        assert [type(a).key for a in dag.operations] == ["fake_asset"]

    def test_non_runnable_spec_rejected(self, tmp_path):
        from interloper.errors import DAGError

        file = tmp_path / "dest.yaml"
        file.write_text("path: interloper.destination.memory.MemoryDestination\n")
        with pytest.raises(DAGError, match="not runnable"):
            il.DAG.from_spec_file(file)


class TestTelemetrySpans:
    """Spans emitted by DAG-level operations."""

    def test_reconstruct_is_traced_with_item_count(self, span_exporter):
        dag = DAG(FakeAsset(), FakeOtherAsset())

        DAGSpec.model_validate_json(dag.to_spec().model_dump_json()).reconstruct()

        spans = [s for s in span_exporter.get_finished_spans() if s.name == "interloper.dag_spec.reconstruct"]
        assert len(spans) == 1
        assert spans[0].attributes is not None
        assert spans[0].attributes["interloper.dag.spec_items"] == 2

    async def test_materialize_wraps_the_run(self, span_exporter):
        il.MemoryDestination.clear()

        @il.asset()
        def solo() -> list[dict[str, Any]]:
            return [{"x": 1}]

        await DAG(solo(id="solo", destinations=[il.MemoryDestination()])).materialize_async()

        spans = {s.name: s for s in span_exporter.get_finished_spans()}
        materialize = spans["interloper.dag.materialize"]
        assert materialize.attributes is not None
        assert materialize.attributes["interloper.dag.operation_count"] == 1
        # The runner's own span nests under the DAG entrypoint.
        run_span = spans["interloper.runner.run"]
        assert run_span.parent is not None
        assert run_span.parent.span_id == materialize.context.span_id


def test_the_incompatible_partitioning_message_names_both_partitionings():
    """The refusal of an edge names how each end is partitioned."""

    @il.asset(partitioning=il.TimePartitionConfig(column="date"))
    def daily() -> list[dict[str, Any]]:
        return []

    @il.asset(partitioning=il.TimePartitionConfig(column="date", granularity=il.TimeGranularity.MONTH))
    def monthly(daily: il.Upstream) -> list[dict[str, Any]]:
        return []

    upstream = daily(id="daily", destinations=[il.MemoryDestination()])
    downstream = monthly(id="monthly", destinations=[il.MemoryDestination()])
    downstream.bind("daily", upstream)

    with pytest.raises(DAGError, match=r"'daily' \(partitioned by day\).*'monthly' \(partitioned by month\)"):
        il.DAG(upstream, downstream)


CONFIGURED = FakeAsset()


class TestFromPaths:
    """A DAG built from dotted import paths."""

    def test_builds_from_workload_classes(self):
        dag = DAG.from_paths([f"{__name__}.FakeAsset"])

        assert [operation.key for operation in dag.operations] == ["fake_asset"]

    def test_an_unimportable_path_is_a_dag_error(self):
        with pytest.raises(DAGError, match=r"failed to import 'nowhere\.Missing'"):
            DAG.from_paths(["nowhere.Missing"])

    def test_builds_from_a_configured_instance(self):
        dag = DAG.from_paths([f"{__name__}.CONFIGURED"])

        assert [operation.key for operation in dag.operations] == ["fake_asset"]
        assert dag.operations[0] is CONFIGURED

    def test_a_non_workload_is_a_dag_error(self):
        with pytest.raises(DAGError, match="neither a Source or Asset class nor an instance of one"):
            DAG.from_paths(["interloper.MemoryDestination"])
