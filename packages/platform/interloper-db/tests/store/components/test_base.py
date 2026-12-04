"""Tests for ``interloper_db.store.components.base``: component rows and what they read as."""

from __future__ import annotations

import datetime as dt
from dataclasses import replace
from typing import Any, ClassVar
from uuid import UUID, uuid4, uuid5

import interloper as il
import pytest
from cryptography.fernet import InvalidToken
from interloper.errors import CatalogKeyError, ConfigError
from interloper.partitioning import TimeGranularity
from sqlalchemy import Engine, event
from sqlmodel import Session, select

from interloper_db import ComponentDriftError, HydrationError, InUseError, NotFoundError, ReadOnlyError
from interloper_db.models import Component, ComponentRelation, table_of
from interloper_db.settings import QuotaSettings
from interloper_db.store import ComponentQuery, RelationQuery, Store
from interloper_db.store.components import ComponentOutline, ComponentStatus
from interloper_db.store.components.declaration import Declaration

_ORG = uuid4()


# -- Test components -----------------------------------------------------------

_DAILY = il.TimePartitionConfig(column="date", allow_window=False)


def _stored(component_db: Engine, from_id: UUID) -> list[ComponentRelation]:
    with Session(component_db) as session:
        return list(session.exec(select(ComponentRelation).where(ComponentRelation.from_id == from_id)).all())


class DemoSource(il.Source):
    """A daily source whose assets form the ``a -> b,c,d -> e`` DAG."""

    ratio: float = il.InputField(default=0.0)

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


class DemoMonthlySource(il.Source):
    """A source whose one asset is partitioned by month."""

    @il.asset(partitioning=il.TimePartitionConfig(column="date", granularity=TimeGranularity.MONTH))
    def monthly(self) -> list[dict]:
        return []


@il.asset(partitioning=_DAILY)
def demo_asset() -> list[dict]:
    return []


class WireConnection(il.Connection):
    """Connection the wire sources bind."""


class PublicToggleConnection(il.Connection):
    """Renewable test connection whose ``auto_renew`` is schema-marked public."""

    api_key: str = il.SecretField()

    def renew(self) -> il.Renewal:
        """Keep the class renewable so ``auto_renew`` stays in its schema.

        Returns:
            An effectless renewal.
        """
        return il.Renewal()


class GuardUpstream(il.Asset):
    """Upstream asset of the delete-guard tests."""

    def data(self, context: il.ExecutionContext) -> list[dict]:
        return []


class GuardRequired(il.Asset):
    """Asset whose required ``up`` relation blocks its upstream's deletion."""

    up = il.Relation("asset", "guard_upstream")

    def data(self, context: il.ExecutionContext, up: il.Upstream) -> list[dict]:
        return []


class GuardOptional(il.Asset):
    """Asset whose ``up`` relation detaches when its upstream goes."""

    up = il.Relation("asset", "guard_upstream", optional=True, on_delete="detach")

    def data(self, context: il.ExecutionContext, up: il.Upstream | None) -> list[dict]:
        return []


class GuardOptionalBlocking(il.Asset):
    """Asset whose ``up`` relation is optional yet keeps the default ``block``."""

    up = il.Relation("asset", "guard_upstream", optional=True)

    def data(self, context: il.ExecutionContext, up: il.Upstream | None) -> list[dict]:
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


class WireDownSource(il.Source):
    """Downstream source: a required connection and a required cross-source upstream."""

    connection: WireConnection

    class Consumer(il.Asset):
        """Asset reading ``wire_up_source.rows``."""

        rows = il.Relation("asset", "wire_up_source.rows")

        def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:
            return []


class WireUpNarrowedSource(il.Source):
    """``wire_up_source`` as a later release declares it: no ``totals``."""

    key = "wire_up_source"

    class Rows(il.Asset):
        """The one asset the narrowed class still declares."""

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


class WireDownOptionalSource(il.Source):
    """Downstream source whose asset reads ``wire_up_source.rows`` detachably."""

    class Reader(il.Asset):
        """Asset with a detaching cross-source upstream."""

        rows = il.Relation("asset", "wire_up_source.rows", optional=True, on_delete="detach")

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


class WireDownMixedSource(il.Source):
    """Downstream source that blocks through its connection and detaches through its asset's upstream."""

    connection: WireConnection

    class Reader(il.Asset):
        """Asset with a detaching cross-source upstream."""

        rows = il.Relation("asset", "wire_up_source.rows", optional=True, on_delete="detach")

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


@il.source(key="entities_source")
class EntitiesSource(il.Source):
    """A source whose one asset is a monthly snapshot."""

    @il.asset(partitioning=il.SnapshotPartitionConfig(column="date", granularity=TimeGranularity.MONTH))
    def entities(self) -> list:  # pragma: no cover
        return []


class DiscriminatedSource(il.Source):
    """Source class whose instances are discriminated by ``account_id``."""

    account_id: str = il.InputField(default="", discriminator=True)

    class DiscriminatedRows(il.Asset):
        """Asset whose table name carries the instance discriminator."""

        def data(self, context: il.ExecutionContext) -> list[dict]:
            return []


def _catalog() -> il.Catalog:
    return il.Catalog.from_assets(
        [
            GuardUpstream,
            GuardRequired,
            GuardOptional,
            GuardOptionalBlocking,
            WireUpSource,
            WireDownSource,
            WireDownOptionalSource,
            WireDownMixedSource,
            DiscriminatedSource,
        ]
    )


@pytest.fixture
def store(component_db: Engine) -> Store:
    """A store whose catalog carries every class declared in this module.

    Returns:
        A store reading and writing the fixture database.
    """
    return Store(catalog=_catalog())


@pytest.fixture
def served(component_db: Engine) -> Store:
    """The same store, for a collection served from ``collection.yaml``.

    Returns:
        A store refusing the app's changes to the collection.
    """
    return Store(catalog=_catalog(), served_from="collection.yaml")


@pytest.fixture
def connection(store: Store) -> Component:
    """A plaintext connection row the wire sources accept.

    Returns:
        The created connection component.
    """
    return store.components.create(_ORG, kind="connection", key="wire_connection", config={}, encrypted=False)


def _child(source: Component, key: str) -> Component:
    return next(child for child in source.children if child.key == key)


class TestCrud:
    """Generic CRUD semantics shared by every kind."""

    def test_secret_kinds_encrypt_config_into_data(self, component_db: Engine):
        store = Store(catalog=il.Catalog(components={}), encrypt=lambda b: b[::-1], decrypt=lambda b: b[::-1])
        row = store.components.create(_ORG, kind="connection", key="conn", name="C", config={"token": "s3cret"})
        assert row.config is None
        assert row.encrypted is True
        assert store.components.read(row).config == {"token": "s3cret"}

    def test_secret_kinds_are_stored_in_plaintext_with_encryption_off(self, store: Store):
        row = store.components.create(_ORG, kind="connection", key="conn", config={"token": "s3cret"})

        assert row.encrypted is False
        assert store.components.read(row).config == {"token": "s3cret"}

    def test_children_rejected_for_childless_kinds(self, store: Store):
        with pytest.raises(ConfigError):
            store.components.create(_ORG, kind="destination", key="dest", children=["a"])

    def test_unknown_child_keys_rejected(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        with pytest.raises(ConfigError, match=r"declares no asset\(s\) \['typo'\]"):
            store.components.create(_ORG, kind="source", key="demo_source", children=["a", "typo"])

    def test_create_refuses_an_unbound_required_relation(self, store: Store):
        # A class declares what it needs to work; a row saved without it
        # would only fail where it runs, without saying why.
        with pytest.raises(ConfigError, match=r"'wire_down_source'\.connection is required"):
            store.components.create(_ORG, kind="source", key="wire_down_source")

    def test_update_refuses_a_row_that_leaves_a_required_relation_unbound(
        self, store: Store, connection: Component, component_db: Engine
    ):
        # A row that predates the guard is caught on its next save, not
        # waved through because the save touched only its config.
        with Session(component_db) as session:
            row = Component(org_id=_ORG, kind="source", key="wire_down_source", name="Legacy")
            session.add(row)
            session.commit()
            row_id = row.id

        with pytest.raises(ConfigError, match=r"'wire_down_source'\.connection is required"):
            store.components.update(row_id, name="Renamed")
        repaired = store.components.update(row_id, name="Renamed", relations={"connection": [connection.id]})
        assert repaired.name == "Renamed"

    def test_create_with_relations_by_name(self, store: Store, connection: Component):
        destination = store.components.create(_ORG, kind="destination", key="dest")

        source = store.components.create(
            _ORG,
            kind="source",
            key="wire_down_source",
            relations={"connection": [connection.id], "destinations": [destination.id]},
        )

        assert {relation.relation for relation in source.out_relations} == {"connection", "destinations"}

    def test_delete_refuses_source_owned_assets(self, store: Store, component_db: Engine):
        job = store.components.create(_ORG, kind="job", key="cron_job")  # any parentable stand-in row
        with Session(component_db) as session:
            child = Component(org_id=_ORG, kind="asset", key="a", parent_id=job.id)
            session.add(child)
            session.commit()
            child_id = child.id
        with pytest.raises(ConfigError):
            store.components.delete(child_id)

    def test_delete_source_removes_child_rows(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        source = store.components.create(_ORG, kind="source", key="demo_source")
        assert source.children

        store.components.delete(source.id)

        # The DB cascade must delete the children — a regression here leaves
        # them behind as orphaned parentless asset rows instead.
        with Session(component_db) as session:
            assert session.exec(select(Component).where(Component.kind == "asset")).all() == []

    def test_delete_cascades_outbound_relations(self, store: Store):
        job = store.components.create(_ORG, kind="job", key="cron_job", name="J")
        asset = store.components.create(_ORG, kind="asset", key="guard_upstream")
        store.relations.add(job.id, relation="targets", to_id=asset.id)

        store.components.delete(job.id)
        assert store.relations.list(_ORG, RelationQuery(limit=None)).items == []

    def test_list_filters_org_and_kinds(self, store: Store):
        store.components.create(_ORG, kind="destination", key="mine")
        store.components.create(_ORG, kind="asset", key="other_kind")
        store.components.create(uuid4(), kind="destination", key="other_org")

        rows = store.components.list(_ORG, ComponentQuery(kind=["destination"], roots_only=False, limit=None)).items
        assert [row.key for row in rows] == ["mine"]
        everything = store.components.list(_ORG, ComponentQuery(roots_only=False, limit=None)).items
        assert {row.key for row in everything} == {"mine", "other_kind"}

    def test_list_searches_name_and_key_and_pages(self, store: Store):
        store.components.create(_ORG, kind="destination", key="bq_raw", name="Raw warehouse")
        store.components.create(_ORG, kind="destination", key="bq_clean", name="Clean")
        store.components.create(_ORG, kind="destination", key="gcs", name="Lake")

        def keys(query: ComponentQuery) -> list[str]:
            return [row.key for row in store.components.list(_ORG, query).items]

        assert set(keys(ComponentQuery(q="BQ", roots_only=False, limit=None))) == {"bq_raw", "bq_clean"}
        assert keys(ComponentQuery(q="warehouse", roots_only=False, limit=None)) == ["bq_raw"]
        assert len(keys(ComponentQuery(roots_only=False, limit=2, offset=1))) == 2
        query = ComponentQuery(kind=["destination"], q="bq", roots_only=False, limit=1)
        page = store.components.list(_ORG, query)
        assert len(page.items) == 1
        assert page.total == 2
        assert store.components.list(uuid4(), ComponentQuery(roots_only=False)).total == 0

    def test_get_component_checks_kind(self, store: Store):
        dest = store.components.create(_ORG, kind="destination", key="dest")
        assert store.components.get(dest.id, kind="destination").id == dest.id
        with pytest.raises(NotFoundError):
            store.components.get(dest.id, kind="asset")

    def test_get_component_checks_org_like_a_missing_row(self, store: Store):
        dest = store.components.create(_ORG, kind="destination", key="dest")
        missing = uuid4()

        assert store.components.get(dest.id, org_id=_ORG).id == dest.id
        with pytest.raises(NotFoundError) as foreign:
            store.components.get(dest.id, org_id=uuid4())
        with pytest.raises(NotFoundError) as absent:
            store.components.get(missing, org_id=_ORG)
        assert str(foreign.value).replace(str(dest.id), "<id>") == str(absent.value).replace(str(missing), "<id>")

    def test_list_roots_nests_owned_components(self, store: Store, connection: Component, component_db: Engine):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")
        store.components.create(uuid4(), kind="connection", key="wire_connection", config={}, encrypted=False)
        # SQLite stamps whole seconds; set the clock apart so the order is the store's, not a tie-break.
        with Session(component_db) as session:
            row = session.get(Component, connection.id)
            assert row is not None
            row.created_at = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
            session.add(row)
            session.commit()

        roots = store.components.list(_ORG, ComponentQuery(limit=None)).items

        assert [row.id for row in roots] == [connection.id, source.id]
        nested = next(row for row in roots if row.id == source.id)
        assert {child.key for child in nested.children} == {"rows", "totals"}

    def test_an_owned_row_reads_its_owner_from_the_listing(self, store: Store, component_db: Engine):
        store.components.create(_ORG, kind="source", key="wire_up_source")
        statements: list[str] = []
        event.listen(component_db, "before_cursor_execute", lambda *args: statements.append(args[2]))

        (nested,) = store.components.list(_ORG, ComponentQuery(limit=None)).items

        assert all(child.parent is nested for child in nested.children)
        assert {child.qualified_key for child in nested.children} == {"wire_up_source.rows", "wire_up_source.totals"}
        # The roots, their relations, their children and the children's relations: siblings hold no row.
        assert len(statements) == 4

    def test_a_relation_target_listed_on_the_page_reads_whole(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")
        totals = _child(source, "totals")
        store.relations.add(totals.id, relation="rows", to_id=_child(source, "rows").id)
        store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [totals.id]})

        roots = store.components.list(_ORG, ComponentQuery(limit=None)).items

        listed = _child(next(row for row in roots if row.id == source.id), "totals")
        assert (listed.created_at, listed.config, listed.qualified_key) == (
            totals.created_at,
            totals.config,
            "wire_up_source.totals",
        )
        assert [(relation.relation, relation.to.key) for relation in listed.out_relations if relation.to] == [
            ("rows", "rows")
        ]

    def test_list_roots_filters_root_kinds(self, store: Store, connection: Component):
        store.components.create(_ORG, kind="source", key="wire_up_source")

        connections = store.components.list(_ORG, ComponentQuery(kind=["connection"], limit=None)).items
        assert [row.id for row in connections] == [connection.id]
        # Owned assets are not roots: a kind filter never surfaces them.
        assert store.components.list(_ORG, ComponentQuery(kind=["asset"], limit=None)).items == []

    def test_roots_only_decides_whether_owned_rows_list_on_their_own(self, store: Store, connection: Component):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")

        roots = store.components.list(_ORG, ComponentQuery(limit=None))
        every_row = store.components.list(_ORG, ComponentQuery(roots_only=False, limit=None))

        assert {row.id for row in roots.items} == {connection.id, source.id}
        assert roots.total == 2
        assert {row.key for row in every_row.items} == {"wire_connection", "wire_up_source", "rows", "totals"}
        assert every_row.total == 4
        owned = store.components.list(_ORG, ComponentQuery(kind=["asset"], roots_only=False, limit=None))
        assert {row.key for row in owned.items} == {"rows", "totals"}
        assert all(row.parent_id == source.id for row in owned.items)

    def test_a_window_reports_the_whole_count(self, store: Store, connection: Component):
        store.components.create(_ORG, kind="source", key="wire_up_source")

        roots = store.components.list(_ORG, ComponentQuery(limit=1))
        every_row = store.components.list(_ORG, ComponentQuery(roots_only=False, limit=1, offset=3))

        assert len(roots.items) == 1
        assert roots.total == 2
        assert len(every_row.items) == 1
        assert every_row.total == 4

    def test_relations_carry_their_target(self, store: Store, connection: Component):
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )

        row = store.components.get(source.id)

        relation = next(r for r in row.out_relations if r.relation == "connection")
        assert relation.to is not None
        assert (relation.to.id, relation.to.key, relation.to.name) == (
            connection.id,
            "wire_connection",
            connection.name,
        )


class TestServedCollection:
    @staticmethod
    def _source(account: str = "acme", handle: str = "source") -> Declaration:
        source_id = uuid5(_ORG, handle)
        return Declaration(
            id=source_id,
            kind="source",
            key="discriminated_source",
            config={"account_id": account},
            children=[
                Declaration(
                    id=Declaration.child_id(source_id, "discriminated_rows"), kind="asset", key="discriminated_rows"
                )
            ],
        )

    @staticmethod
    def _job(cron: str) -> Declaration:
        return Declaration(id=uuid5(_ORG, "job"), kind="job", key="cron_job", config={"cron": cron})

    @staticmethod
    def _wired(
        *,
        consumer_reads_rows: bool = True,
        up_assets: tuple[str, ...] = ("rows", "totals"),
        down: tuple[str, str] = ("wire_down_optional_source", "reader"),
    ) -> list[Declaration]:
        up_id, down_id = uuid5(_ORG, "up"), uuid5(_ORG, "down")
        rows_id = Declaration.child_id(up_id, "rows")
        up = Declaration(
            id=up_id,
            kind="source",
            key="wire_up_source",
            children=[
                Declaration(
                    id=Declaration.child_id(up_id, key),
                    kind="asset",
                    key=key,
                    relations={"rows": [rows_id]} if key == "totals" and "rows" in up_assets else {},
                )
                for key in up_assets
            ],
        )
        down_key, down_asset = down
        downstream = Declaration(
            id=down_id,
            kind="source",
            key=down_key,
            children=[
                Declaration(
                    id=Declaration.child_id(down_id, down_asset),
                    kind="asset",
                    key=down_asset,
                    relations={"rows": [rows_id]} if consumer_reads_rows else {},
                )
            ],
        )
        return [up, downstream]

    def test_declared_upstream_sources_are_applied_as_rows_that_narrow(self, store: Store):
        up, down = self._wired(consumer_reads_rows=False)
        narrowed = replace(down, relations={il.UPSTREAM: [up.id]})

        store.components.apply(_ORG, [up, narrowed])

        rows = store.relations.list(_ORG, RelationQuery(relation=il.UPSTREAM)).items
        assert [(edge.from_id, edge.to_id) for edge in rows] == [(down.id, up.id)]
        reader = Declaration.child_id(down.id, "reader")
        followed = store.relations.list(_ORG, RelationQuery(relation="rows")).items
        assert {edge.to_id for edge in followed if edge.from_id == reader} == {Declaration.child_id(up.id, "rows")}

    def test_a_declaration_creates_its_rows_with_their_ids(self, store: Store):
        source = self._source()

        applied = store.components.apply(_ORG, [source])

        assert (applied.written, applied.created, applied.deleted) == (1, [source.id], [])
        row = store.components.get(source.id)
        assert row.config == {"account_id": "acme"}
        assert [child.id for child in row.children] == [uuid5(source.id, "discriminated_rows")]

    def test_an_unchanged_declaration_is_not_written_again(self, store: Store):
        store.components.apply(_ORG, [self._source()])
        store.components.merge_config(self._source().id, {"renewed": True})

        applied = store.components.apply(_ORG, [self._source()])

        assert (applied.written, applied.created, applied.deleted) == (1, [], [])
        assert store.components.get(self._source().id).config == {"account_id": "acme", "renewed": True}

    def test_an_edited_declaration_is_written_as_the_file_says(self, store: Store):
        store.components.apply(_ORG, [self._source("acme")])
        store.components.merge_config(self._source().id, {"renewed": True})

        store.components.apply(_ORG, [self._source("globex")])

        assert store.components.get(self._source().id).config == {"account_id": "globex"}

    def test_an_edited_job_is_rescheduled_from_what_the_file_says_now(self, store: Store):
        store.components.apply(_ORG, [self._job("0 6 * * *")])
        store.components.stamp_state(self._job("").id, next_run_at="2026-11-22T06:00:00+00:00")

        store.components.apply(_ORG, [self._job("0 7 * * *")])

        assert (store.components.get(self._job("").id).state or {}).get("next_run_at") is None

    def test_an_unchanged_job_keeps_its_next_run(self, store: Store):
        store.components.apply(_ORG, [self._job("0 6 * * *")])
        store.components.stamp_state(self._job("").id, next_run_at="2026-11-22T06:00:00+00:00")

        store.components.apply(_ORG, [self._job("0 6 * * *")])

        assert (store.components.get(self._job("").id).state or {})["next_run_at"] == "2026-11-22T06:00:00+00:00"

    def test_what_the_files_no_longer_declare_is_deleted_with_what_refers_to_it(self, store: Store):
        upstream = Declaration(id=uuid5(_ORG, "upstream"), kind="asset", key="guard_upstream")
        reader = Declaration(
            id=uuid5(_ORG, "reader"), kind="asset", key="guard_required", relations={"up": [upstream.id]}
        )
        store.components.apply(_ORG, [upstream, reader, self._source()])

        applied = store.components.apply(_ORG, [self._source()])

        assert sorted(applied.deleted) == sorted([upstream.id, reader.id])
        for deleted in (upstream.id, reader.id):
            with pytest.raises(NotFoundError):
                store.components.get(deleted)

    def test_a_relation_the_file_does_not_bind_is_left_empty(self, store: Store, component_db: Engine):
        upstream = Declaration(id=uuid5(_ORG, "upstream"), kind="asset", key="guard_upstream")
        reader = Declaration(
            id=uuid5(_ORG, "reader"), kind="asset", key="guard_optional", relations={"up": [upstream.id]}
        )
        store.components.apply(_ORG, [upstream, reader])

        store.components.apply(_ORG, [upstream, Declaration(id=reader.id, kind="asset", key="guard_optional")])

        assert _stored(component_db, reader.id) == []

    def test_an_asset_s_relation_to_another_source_s_asset_is_bound_and_cleared_with_the_file(
        self, store: Store, component_db: Engine
    ):
        up, down = self._wired()
        assert up.children and down.children
        reader_id, rows_id = down.children[0].id, up.children[0].id

        store.components.apply(_ORG, [up, down])
        bound = _stored(component_db, reader_id)
        store.components.apply(_ORG, self._wired(consumer_reads_rows=False))

        assert (reader_id, rows_id) in {(edge.from_id, edge.to_id) for edge in bound}
        assert _stored(component_db, reader_id) == []

    def test_an_asset_dropped_with_what_requires_it_applies_at_once(self, store: Store):
        up, down = self._wired(down=("wire_down_source", "consumer"))
        store.components.apply(_ORG, [up, down])

        (narrowed, _) = self._wired(up_assets=("totals",), down=("wire_down_source", "consumer"))
        applied = store.components.apply(_ORG, [narrowed])

        assert applied.deleted == [down.id]
        assert [child.key for child in store.components.get(up.id).children] == ["totals"]

    def test_a_new_handle_for_the_same_source_swaps_the_rows(self, store: Store):
        store.components.apply(_ORG, [self._source()])

        applied = store.components.apply(_ORG, [self._source(handle="paris")])

        assert (applied.created, applied.deleted) == ([self._source(handle="paris").id], [self._source().id])

    def test_a_source_made_in_the_app_gets_fresh_asset_ids(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "a"})

        assert [child.id for child in source.children] != [uuid5(source.id, "discriminated_rows")]

    def test_a_served_collection_refuses_every_change_the_app_asks_for(self, served: Store):
        upstream = Declaration(id=uuid5(_ORG, "upstream"), kind="asset", key="guard_upstream")
        reader = Declaration(id=uuid5(_ORG, "reader"), kind="asset", key="guard_optional")
        served.components.apply(_ORG, [upstream, reader])

        refusal = r"served from collection\.yaml: change it there"
        with pytest.raises(ReadOnlyError, match=refusal):
            served.components.create(_ORG, kind="asset", key="guard_upstream")
        with pytest.raises(ReadOnlyError, match=refusal):
            served.components.update(reader.id, name="Renamed")
        with pytest.raises(ReadOnlyError, match=refusal):
            served.components.delete(reader.id)
        with pytest.raises(ReadOnlyError, match=refusal):
            served.relations.add(reader.id, relation="up", to_id=upstream.id)
        with pytest.raises(ReadOnlyError, match=refusal):
            served.relations.delete(reader.id, relation="up", to_id=upstream.id)

    def test_a_served_collection_takes_the_platform_s_own_writes(self, served: Store):
        served.components.apply(_ORG, [self._job("0 6 * * *")])

        served.components.stamp_state(self._job("").id, next_run_at="2026-11-22T06:00:00+00:00")
        served.components.merge_config(self._job("").id, {"renewed": True})

        row = served.components.get(self._job("").id)
        assert ((row.state or {})["next_run_at"], (row.config or {})["renewed"]) == ("2026-11-22T06:00:00+00:00", True)


class TestDeleteInUseGuard:
    """A relation destination cannot be deleted while consuming referrers exist."""

    def test_bound_connection_blocks_delete_and_names_referrer(self, store: Store, connection: Component):
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", name="Down", relations={"connection": [connection.id]}
        )

        with pytest.raises(InUseError) as excinfo:
            store.components.delete(connection.id)
        assert excinfo.value.referrers == [
            {"id": str(source.id), "kind": "source", "key": "wire_down_source", "name": "Down"}
        ]
        assert "in use by Down" in str(excinfo.value)

    def test_bound_destination_blocks_delete_and_names_referrer(self, store: Store, connection: Component):
        destination = store.components.create(_ORG, kind="destination", key="dest")
        source = store.components.create(
            _ORG,
            kind="source",
            key="wire_down_source",
            name="Down",
            relations={"connection": [connection.id], "destinations": [destination.id]},
        )

        # ``destinations`` is optional and many-valued yet keeps the default
        # ``block``: a source writing to a destination consumes it, so the
        # destination may not be deleted from under it.
        with pytest.raises(InUseError) as excinfo:
            store.components.delete(destination.id)
        assert [r["id"] for r in excinfo.value.referrers] == [str(source.id)]
        assert "in use by Down" in str(excinfo.value)

    def test_delete_succeeds_after_repointing(self, store: Store, connection: Component):
        other = store.components.create(_ORG, kind="connection", key="wire_connection", config={}, encrypted=False)
        source = store.components.create(
            _ORG, kind="source", key="wire_down_source", relations={"connection": [connection.id]}
        )

        # A required relation is repointed rather than emptied, which is what
        # releases the connection the source used to consume.
        store.relations.add(source.id, relation="connection", to_id=other.id)

        store.components.delete(connection.id)
        with pytest.raises(NotFoundError):
            store.components.get(connection.id)

    def test_job_targets_detach(self, store: Store):
        asset = store.components.create(_ORG, kind="asset", key="guard_upstream")
        job = store.components.create(_ORG, kind="job", key="cron_job", name="J", relations={"targets": [asset.id]})

        store.components.delete(asset.id)
        assert store.components.get(job.id).id == job.id
        assert store.relations.list(_ORG, RelationQuery(limit=None)).items == []

    def test_hook_watches_detach(self, store: Store):
        asset = store.components.create(_ORG, kind="asset", key="guard_upstream")
        hook = store.components.create(_ORG, kind="hook", key="webhook", name="H", relations={"watches": [asset.id]})

        store.components.delete(asset.id)
        assert store.components.get(hook.id).id == hook.id
        assert store.relations.list(_ORG, RelationQuery(limit=None)).items == []

    def test_blocking_relation_wins_over_detaching(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream", name="Up")
        consumer = store.components.create(
            _ORG, kind="asset", key="guard_required", name="A", relations={"up": [upstream.id]}
        )
        store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [consumer.id]})

        # The consumer both requires the upstream (blocking its deletion) and
        # is a job target (detachable), so deleting the consumer succeeds
        # while deleting the upstream does not.
        with pytest.raises(InUseError):
            store.components.delete(upstream.id)
        store.components.delete(consumer.id)

    def test_referrer_through_child_reports_parent(self, store: Store, connection: Component):
        up = store.components.create(_ORG, kind="source", key="wire_up_source", name="Up")
        down = store.components.create(
            _ORG, kind="source", key="wire_down_source", name="Down", relations={"connection": [connection.id]}
        )
        store.relations.add(_child(down, "consumer").id, relation="rows", to_id=_child(up, "rows").id)

        with pytest.raises(InUseError) as excinfo:
            store.components.delete(up.id)
        assert [r["id"] for r in excinfo.value.referrers] == [str(down.id)]

    def test_intra_subtree_relations_do_not_block(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")
        # the source's own sibling edge
        assert store.relations.list(_ORG, RelationQuery(relation="rows", limit=None)).items != []

        store.components.delete(source.id)
        with pytest.raises(NotFoundError):
            store.components.get(source.id)


class TestUpstreamDeleteSemantics:
    """``on_delete`` alone decides: a ``block`` upstream relation refuses the deletion, a ``detach`` one gives way."""

    def test_delete_blocks_on_blocking_referrer_and_detaches_the_detaching_one(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream", name="Up")
        blocking = store.components.create(
            _ORG, kind="asset", key="guard_required", name="Req", relations={"up": [upstream.id]}
        )
        detaching = store.components.create(
            _ORG, kind="asset", key="guard_optional", name="Opt", relations={"up": [upstream.id]}
        )

        with pytest.raises(InUseError) as excinfo:
            store.components.delete(upstream.id)
        assert [r["id"] for r in excinfo.value.referrers] == [str(blocking.id)]

        store.components.delete(blocking.id)
        store.components.delete(upstream.id)

        assert store.components.get(detaching.id).id == detaching.id
        assert store.relations.list(_ORG, RelationQuery(relation="up", limit=None)).items == []

    def test_an_optional_relation_keeping_the_default_policy_blocks(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream", name="Up")
        referrer = store.components.create(
            _ORG, kind="asset", key="guard_optional_blocking", name="Opt", relations={"up": [upstream.id]}
        )

        # The two knobs are independent: the relation may be left unbound
        # (``optional``), which says nothing about deleting what it holds.
        with pytest.raises(InUseError) as excinfo:
            store.components.delete(upstream.id)
        assert [r["id"] for r in excinfo.value.referrers] == [str(referrer.id)]


class TestDeleteImpact:
    """The delete preview: who blocks, who detaches, before anything is deleted."""

    def test_splits_blocking_from_detaching_referrers(self, store: Store):
        upstream = store.components.create(_ORG, kind="asset", key="guard_upstream", name="Up")
        blocking = store.components.create(
            _ORG, kind="asset", key="guard_required", name="Req", relations={"up": [upstream.id]}
        )
        detaching = store.components.create(
            _ORG, kind="asset", key="guard_optional", name="Opt", relations={"up": [upstream.id]}
        )

        impact = store.components.delete_impact([upstream.id])

        assert [r["id"] for r in impact.blocking] == [str(blocking.id)]
        assert impact.detaching == [{"id": str(detaching.id), "kind": "asset", "key": "guard_optional", "name": "Opt"}]
        assert store.components.get(upstream.id).id == upstream.id  # a preview deletes nothing

    def test_a_referrer_that_blocks_anywhere_is_only_blocking(self, store: Store, connection: Component):
        up = store.components.create(_ORG, kind="source", key="wire_up_source", name="Up")
        mixed = store.components.create(
            _ORG, kind="source", key="wire_down_mixed_source", name="Mixed", relations={"connection": [connection.id]}
        )
        store.relations.add(_child(mixed, "reader").id, relation="rows", to_id=_child(up, "rows").id)

        # One referrer, two outcomes: it blocks on its connection and detaches
        # on its asset's upstream. Blocking is the only honest answer.
        impact = store.components.delete_impact([connection.id, up.id])

        assert [r["id"] for r in impact.blocking] == [str(mixed.id)]
        assert impact.detaching == []

    def test_a_referrer_through_an_owned_component_reports_its_owner(self, store: Store, connection: Component):
        up = store.components.create(_ORG, kind="source", key="wire_up_source", name="Up")
        down = store.components.create(
            _ORG, kind="source", key="wire_down_source", name="Down", relations={"connection": [connection.id]}
        )
        store.relations.add(_child(down, "consumer").id, relation="rows", to_id=_child(up, "rows").id)

        impact = store.components.delete_impact([up.id])

        assert [r["id"] for r in impact.blocking] == [str(down.id)]

    def test_relations_inside_the_subtree_do_not_count(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")

        impact = store.components.delete_impact([source.id])

        assert (impact.blocking, impact.detaching) == ([], [])

    def test_an_unknown_id_is_not_found(self, store: Store):
        with pytest.raises(NotFoundError):
            store.components.delete_impact([uuid4()])


class TestUpstreamSourceGuard:
    """A source another component binds as an upstream source cannot be deleted while bound."""

    def test_an_upstream_source_cannot_be_deleted(self, store: Store):
        up = store.components.create(_ORG, kind="source", key="wire_up_source", name="Up")
        down = store.components.create(_ORG, kind="source", key="wire_down_optional_source", name="Down")
        store.relations.add(down.id, relation=il.UPSTREAM, to_id=up.id)

        impact = store.components.delete_impact([up.id])

        assert [referrer["id"] for referrer in impact.blocking] == [str(down.id)]
        with pytest.raises(InUseError):
            store.components.delete(up.id)

    def test_an_assets_upstream_sources_block_through_its_owner(self, store: Store):
        up = store.components.create(_ORG, kind="source", key="wire_up_source", name="Up")
        down = store.components.create(_ORG, kind="source", key="wire_down_optional_source", name="Down")
        store.relations.add(_child(down, "reader").id, relation=il.UPSTREAM, to_id=up.id)

        impact = store.components.delete_impact([up.id])

        assert [referrer["id"] for referrer in impact.blocking] == [str(down.id)]


class TestIntraSourceWiring:
    """Sibling relation edges are derived idempotently over the full child set."""

    @pytest.fixture
    def demo_store(self, component_db: Engine) -> Store:
        """A store whose catalog carries the demo source's ``a -> b,c,d -> e`` DAG.

        Returns:
            A store reading and writing the fixture database.
        """
        return Store(catalog=il.Catalog.from_assets([DemoSource]))

    def test_create_source_binds_sibling_relations(self, store: Store):
        source = store.components.create(_ORG, kind="source", key="wire_up_source")

        rows = store.relations.list(_ORG, RelationQuery(from_kind="asset", to_kind="asset", limit=None)).items
        assert {(row.relation, row.to_id) for row in rows} == {("rows", _child(source, "rows").id)}

    def test_full_dag_wired_on_create(self, demo_store: Store):
        demo_store.components.create(_ORG, kind="source", key="demo_source")
        edges = demo_store.relations.list(_ORG, RelationQuery(from_kind="asset", to_kind="asset", limit=None)).items
        assert len(edges) == 6  # b,c,d -> a and e -> b,c,d

    def test_children_enabled_later_get_inbound_edges(self, demo_store: Store):
        source = demo_store.components.create(_ORG, kind="source", key="demo_source", children=["b", "e"])
        edges = demo_store.relations.list(_ORG, RelationQuery(limit=None)).items
        assert [row.relation for row in edges] == ["b"]  # only e -> b

        updated = demo_store.components.update(source.id, children=["a", "b", "e"])
        edges = demo_store.relations.list(_ORG, RelationQuery(limit=None)).items
        by_name = {row.relation: (row.from_id, row.to_id) for row in edges}
        assert set(by_name) == {"a", "b"}
        assert by_name["a"] == (_child(updated, "b").id, _child(updated, "a").id)

    def test_wiring_is_idempotent(self, demo_store: Store):
        source = demo_store.components.create(_ORG, kind="source", key="demo_source")
        demo_store.components.update(source.id, name="renamed")
        demo_store.components.update(source.id, children=["a", "b", "c", "d", "e"])
        assert len(demo_store.relations.list(_ORG, RelationQuery(limit=None)).items) == 6

    def test_update_without_children_leaves_child_set_untouched(self, demo_store: Store):
        source = demo_store.components.create(_ORG, kind="source", key="demo_source", children=["b", "e"])
        updated = demo_store.components.update(source.id, name="renamed")
        assert {child.key for child in updated.children} == {"b", "e"}


class TestChildRemovalGuard:
    """Narrowing a source's child set honors the delete guard's semantics."""

    def test_removing_child_with_required_external_upstream_blocked(self, store: Store, connection: Component):
        up = store.components.create(_ORG, kind="source", key="wire_up_source", name="Up")
        down = store.components.create(
            _ORG, kind="source", key="wire_down_source", name="Down", relations={"connection": [connection.id]}
        )
        store.relations.add(_child(down, "consumer").id, relation="rows", to_id=_child(up, "rows").id)

        with pytest.raises(InUseError) as excinfo:
            store.components.update(up.id, children=[])
        assert [r["id"] for r in excinfo.value.referrers] == [str(down.id)]
        assert store.relations.list(_ORG, RelationQuery(relation="rows", limit=None)).items != []

    def test_removing_child_with_detaching_external_upstream_detaches(self, store: Store):
        up = store.components.create(_ORG, kind="source", key="wire_up_source")
        down = store.components.create(_ORG, kind="source", key="wire_down_optional_source")
        store.relations.add(_child(down, "reader").id, relation="rows", to_id=_child(up, "rows").id)

        updated = store.components.update(up.id, children=[])
        assert updated.children == []
        assert store.relations.list(_ORG, RelationQuery(relation="rows", limit=None)).items == []

    def test_intra_source_reshape_not_blocked(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        source = store.components.create(_ORG, kind="source", key="demo_source")
        updated = store.components.update(source.id, children=["a"])
        assert [child.key for child in updated.children] == ["a"]
        assert store.relations.list(_ORG, RelationQuery(limit=None)).items == []


class TestSourceCollisionGuard:
    """A second source instance may not target the same physical tables."""

    @pytest.fixture
    def guard_store(self, component_db: Engine) -> Store:
        """A store carrying one discriminated and one undiscriminated source.

        Returns:
            A store reading and writing the fixture database.
        """
        return Store(catalog=il.Catalog.from_assets([DemoSource, DiscriminatedSource]))

    def test_same_alias_rejected(self, guard_store: Store):
        guard_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})
        with pytest.raises(ConfigError, match="materializing to"):
            guard_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})

    def test_distinct_alias_allowed(self, guard_store: Store):
        guard_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})
        second = guard_store.components.create(
            _ORG, kind="source", key="discriminated_source", config={"account_id": "2"}
        )
        assert second.id is not None

    def test_alias_compared_after_sanitization(self, guard_store: Store):
        guard_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "act-1"})
        with pytest.raises(ConfigError, match="materializing to"):
            guard_store.components.create(
                _ORG, kind="source", key="discriminated_source", config={"account_id": "ACT_1"}
            )

    def test_undiscriminated_source_needs_distinct_dataset(self, guard_store: Store):
        guard_store.components.create(_ORG, kind="source", key="demo_source")
        with pytest.raises(ConfigError, match="materializing to"):
            guard_store.components.create(_ORG, kind="source", key="demo_source")
        second = guard_store.components.create(_ORG, kind="source", key="demo_source", config={"dataset": "other"})
        assert second.id is not None

    def test_update_into_collision_rejected(self, guard_store: Store):
        guard_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})
        second = guard_store.components.create(
            _ORG, kind="source", key="discriminated_source", config={"account_id": "2"}
        )
        with pytest.raises(ConfigError, match="materializing to"):
            guard_store.components.update(second.id, config={"account_id": "1"})

    def test_other_org_does_not_collide(self, guard_store: Store):
        guard_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})
        other = guard_store.components.create(
            uuid4(), kind="source", key="discriminated_source", config={"account_id": "1"}
        )
        assert other.id is not None


class TestDerivedNames:
    """A blank ``components.name`` defaults to the instance's derived display name."""

    @pytest.fixture
    def name_store(self, component_db: Engine) -> Store:
        """A store carrying the discriminated source, whose name is derivable.

        Returns:
            A store reading and writing the fixture database.
        """
        return Store(catalog=il.Catalog.from_assets([DiscriminatedSource]))

    def test_blank_name_defaults_to_instance_name(self, name_store: Store):
        row = name_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})
        assert row.name == "1"

    def test_explicit_name_wins(self, name_store: Store):
        row = name_store.components.create(
            _ORG, kind="source", key="discriminated_source", name="Mine", config={"account_id": "1"}
        )
        assert row.name == "Mine"

    def test_default_name_follows_config_change(self, name_store: Store):
        row = name_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})
        updated = name_store.components.update(row.id, config={"account_id": "2"})
        assert updated.name == "2"

    def test_customized_name_untouched_by_config_change(self, name_store: Store):
        row = name_store.components.create(_ORG, kind="source", key="discriminated_source", config={"account_id": "1"})
        name_store.components.update(row.id, name="Mine")
        updated = name_store.components.update(row.id, config={"account_id": "2"})
        assert updated.name == "Mine"

    def test_unresolvable_key_leaves_name_blank(self, store: Store):
        row = store.components.create(_ORG, kind="destination", key="ghost")
        assert row.name is None

    def test_a_drifted_key_derives_no_name(self, component_db: Engine):
        writer = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = writer.components.create(_ORG, kind="source", key="demo_source", config={})
        reader = Store(catalog=il.Catalog(components={}))

        assert reader.components._derived_name(row, row.config) is None

    def test_a_kind_mismatch_derives_no_name(self, component_db: Engine):
        # The stored kind and the catalog class disagree, so nothing is derivable.
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = store.components.create(_ORG, kind="source", key="demo_source")
        row.kind = "destination"

        assert store.components._derived_name(row, {}) is None

    def test_an_unconstructable_config_derives_no_name(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = store.components.create(_ORG, kind="source", key="demo_source")

        assert store.components._derived_name(row, {"ratio": "not-a-float"}) is None


class TestDiscriminator:
    """A row's discriminator is read off its stored config, without constructing the class."""

    @pytest.fixture
    def discriminated_store(self, component_db: Engine) -> Store:
        """A store carrying the discriminated source.

        Returns:
            A store reading and writing the fixture database.
        """
        return Store(catalog=il.Catalog.from_assets([DiscriminatedSource]))

    def test_discriminated_source_exposes_its_value(self, discriminated_store: Store):
        row = discriminated_store.components.create(
            _ORG, kind="source", key="discriminated_source", name="My account", config={"account_id": "act_1"}
        )
        assert discriminated_store.components.read(row).discriminator == "act_1"

    def test_blank_value_is_none(self, discriminated_store: Store):
        row = discriminated_store.components.create(
            _ORG, kind="source", key="discriminated_source", config={"account_id": ""}
        )
        assert discriminated_store.components.read(row).discriminator is None

    def test_undiscriminated_class_is_none(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = store.components.create(_ORG, kind="source", key="demo_source")
        assert store.components.read(row).discriminator is None

    def test_drifted_key_is_none(self, discriminated_store: Store):
        row = discriminated_store.components.create(
            _ORG, kind="source", key="discriminated_source", config={"account_id": "act_1"}
        )
        reader = Store(catalog=il.Catalog(components={}))
        assert reader.components.read(row).discriminator is None


class TestTelemetry:
    """Hydration is traced where it happens."""

    def test_load_emits_a_span_per_hydration(self, component_db: Engine, span_exporter):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        source = store.components.create(_ORG, kind="source", key="demo_source")

        store.components.load(source.id)

        spans = [s for s in span_exporter.get_finished_spans() if s.name == "interloper.store.load"]
        assert len(spans) == 1
        assert spans[0].attributes is not None
        assert spans[0].attributes["interloper.target.id"] == str(source.id)


class TestQuotaGates:
    """Capacity quotas gate source creation and the child-asset set size."""

    def _store(self, **limits: int | None) -> Store:

        return Store(catalog=il.Catalog.from_assets([DemoSource]), quota_defaults=QuotaSettings.model_validate(limits))

    def test_source_limit_blocks_creation(self, component_db: Engine):
        from interloper_db import QuotaExceededError

        store = self._store(max_sources=1)
        store.components.create(_ORG, kind="source", key="demo_source", children=["a"])
        with pytest.raises(QuotaExceededError) as excinfo:
            store.components.create(_ORG, kind="source", key="demo_source", children=["a"])
        assert excinfo.value.quota == "max_sources"
        assert (excinfo.value.limit, excinfo.value.used) == (1, 1)

    def test_source_limit_org_override_wins(self, component_db: Engine):
        from interloper_db import QuotaExceededError
        from interloper_db.models import Quota

        store = self._store(max_sources=1)
        with Session(component_db) as session:
            session.add(Quota(org_id=_ORG, key="max_sources", limit=2))
            session.commit()
        store.components.create(_ORG, kind="source", key="demo_source", children=["a"], config={"dataset": "one"})
        store.components.create(_ORG, kind="source", key="demo_source", children=["a"], config={"dataset": "two"})
        with pytest.raises(QuotaExceededError):
            store.components.create(_ORG, kind="source", key="demo_source", children=["a"], config={"dataset": "3"})

    def test_asset_limit_blocks_large_child_set(self, component_db: Engine):
        from interloper_db import QuotaExceededError

        store = self._store(max_assets_per_source=2)
        source = store.components.create(_ORG, kind="source", key="demo_source", children=["a", "b"])
        with pytest.raises(QuotaExceededError) as excinfo:
            store.components.update(source.id, children=["a", "b", "c"])
        assert excinfo.value.quota == "max_assets_per_source"
        # Creation with the full catalog set (children=None -> 5 assets) is also gated.
        with pytest.raises(QuotaExceededError):
            store.components.create(_ORG, kind="source", key="demo_source", config={"dataset": "full"})
        # Shrinking or staying within the limit is fine.
        assert {c.key for c in store.components.update(source.id, children=["a"]).children} == {"a"}

    def test_unconfigured_quotas_gate_nothing(self, component_db: Engine):
        store = self._store()
        for dataset in ("one", "two", "three"):
            store.components.create(_ORG, kind="source", key="demo_source", config={"dataset": dataset})


class TestStatus:
    """A row's usability status: its catalog key, then its stored payload."""

    @pytest.fixture
    def demo_store(self, component_db: Engine) -> Store:
        """A store carrying the demo source.

        Returns:
            A store reading and writing the fixture database.
        """
        return Store(catalog=il.Catalog.from_assets([DemoSource]))

    def test_live_source_is_ok(self, demo_store: Store):
        row = demo_store.components.create(_ORG, kind="source", key=DemoSource.key)
        assert demo_store.components.read(row).status is ComponentStatus.OK

    def test_owned_asset_resolves_through_its_parent(self, demo_store: Store):
        # The child rows nested under a fetched source carry no loaded parent:
        # resolving one has to reach a row away, not lazy-load a detached edge.
        source = demo_store.components.create(_ORG, kind="source", key=DemoSource.key)
        child = _child(demo_store.components.get(source.id), "a")
        assert demo_store.components.read(child).status is ComponentStatus.OK

    @pytest.mark.parametrize(
        ("enabled", "source_key", "key", "status"),
        [
            ([DemoSource], None, "demo_source", ComponentStatus.OK),
            ([], None, "demo_source", ComponentStatus.DISABLED),
            ([], None, "gone_from_code", ComponentStatus.MISSING),
            ([DemoSource], "demo_source", "a", ComponentStatus.OK),
            ([DemoSource], "demo_source", "renamed_away", ComponentStatus.MISSING),
            ([], "demo_source", "a", ComponentStatus.DISABLED),
            ([], "gone_source", "a", ComponentStatus.MISSING),
        ],
    )
    def test_a_key_resolves_here_in_the_installed_code_or_nowhere(
        self,
        component_db: Engine,
        monkeypatch: pytest.MonkeyPatch,
        enabled: list[type[il.Source]],
        source_key: str | None,
        key: str,
        status: ComponentStatus,
    ):
        # The installed code is the demo source alone; an owned asset reads by
        # its qualified key, so its source's drift cascades to it.
        monkeypatch.setattr(il.Catalog, "discover", classmethod(lambda cls: il.Catalog.from_assets([DemoSource])))
        store = Store(catalog=il.Catalog.from_assets(enabled))
        parent = Component(org_id=_ORG, kind="source", key=source_key) if source_key else None
        row = Component(org_id=_ORG, kind="asset" if parent else "source", key=key, parent=parent)

        assert store.components.read(row).status is status

    def test_key_outside_the_catalog_is_missing(self, store: Store):
        row = Component(org_id=_ORG, kind="source", key="gone_source")
        assert store.components.read(row).status is ComponentStatus.MISSING

    def test_payload_the_key_cannot_decrypt_is_unreadable(self, component_db: Engine):
        catalog = il.Catalog(components={PublicToggleConnection.key: PublicToggleConnection.definition()})
        written = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=lambda b: b[::-1])
        row = written.components.create(
            _ORG, kind="connection", key=PublicToggleConnection.key, config={"api_key": "s3cret"}
        )

        # Same row, a store whose cipher rejects what the other one wrote.
        def _wrong_key(_data: bytes) -> bytes:
            raise InvalidToken

        rotated = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=_wrong_key)
        assert rotated.components.read(row).status is ComponentStatus.UNREADABLE
        # Drift outranks it: without a resolvable key there is no schema to read against.
        assert Store(catalog=il.Catalog(components={}), decrypt=_wrong_key).components.read(row).status is (
            ComponentStatus.MISSING
        )

    def test_plaintext_rows_are_never_decrypted(self, demo_store: Store):
        row = demo_store.components.create(_ORG, kind="source", key=DemoSource.key)
        assert not row.encrypted
        assert demo_store.components.read(row).status is ComponentStatus.OK

    def test_a_standalone_asset_resolves_flat(self, store: Store):
        row = Component(org_id=_ORG, kind="asset", key="guard_upstream")
        assert store.components.read(row).status is ComponentStatus.OK


class TestReading:
    """One decode per row: status, payload, public subset and discriminator together."""

    @staticmethod
    def _counting_store(catalog: il.Catalog) -> tuple[Store, list[bytes]]:
        """A store whose cipher records every decrypt it is asked for.

        Args:
            catalog: Catalog the store resolves its keys against.

        Returns:
            The store and the list its decrypt calls are recorded in.
        """
        calls: list[bytes] = []

        def _decrypt(data: bytes) -> bytes:
            calls.append(data)
            return data[::-1]

        return Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=_decrypt), calls

    def test_reads_a_secret_row_with_one_decrypt(self, component_db: Engine):
        catalog = il.Catalog(components={PublicToggleConnection.key: PublicToggleConnection.definition()})
        store, calls = self._counting_store(catalog)
        row = store.components.create(
            _ORG,
            kind="connection",
            key=PublicToggleConnection.key,
            config={"api_key": "s3cret", "auto_renew": False},
        )
        calls.clear()

        reading = store.components.read(row)

        assert len(calls) == 1
        assert reading.status is ComponentStatus.OK
        assert reading.config == {"api_key": "s3cret", "auto_renew": False}
        assert reading.public_config == {"auto_renew": False}
        assert reading.discriminator is None

    def test_an_unreadable_row_discloses_nothing(self, component_db: Engine):
        catalog = il.Catalog(components={PublicToggleConnection.key: PublicToggleConnection.definition()})
        written, _ = self._counting_store(catalog)
        row = written.components.create(
            _ORG, kind="connection", key=PublicToggleConnection.key, config={"api_key": "s"}
        )

        def _wrong_key(_data: bytes) -> bytes:
            raise InvalidToken

        reading = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=_wrong_key).components.read(row)

        assert reading.status is ComponentStatus.UNREADABLE
        assert reading.config is None
        assert reading.public_config == {}

    def test_a_drifted_plain_row_keeps_its_config(self, store: Store):
        row = Component(org_id=_ORG, kind="job", key="gone_job", config={"cron": "0 * * * *"})

        reading = store.components.read(row)

        assert reading.status is ComponentStatus.MISSING
        assert reading.config == {"cron": "0 * * * *"}
        assert reading.public_config == {}


class TestOutlines:
    """Every component of an organisation as ``read`` tells its state, without loading its row."""

    @pytest.fixture
    def installed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Hold the installed code to the two demo sources, of which a store's catalog exposes one."""
        code = il.Catalog.from_assets([DemoSource, DemoMonthlySource])
        monkeypatch.setattr(il.Catalog, "discover", classmethod(lambda cls: code))

    @staticmethod
    def _rows(engine: Engine, org_id: UUID) -> list[Component]:
        """Seed an organisation with live, drifted and disabled rows.

        Args:
            engine: The database to write to.
            org_id: The organisation owning the rows.

        Returns:
            The rows, their parents loaded.
        """
        live = Component(org_id=org_id, kind="source", key=DemoSource.key, name="Live", config={"start": "2026-01-01"})
        twin = Component(org_id=org_id, kind="source", key=DemoSource.key, config={"enabled": False})
        gone = Component(org_id=org_id, kind="source", key="gone_source", config={})
        rows = [
            live,
            twin,
            gone,
            Component(org_id=org_id, kind="asset", key="a", parent=live, config={"enabled": True}),
            Component(org_id=org_id, kind="asset", key="a", parent=twin, config={"enabled": None}),
            Component(org_id=org_id, kind="asset", key="renamed_away", parent=live, config={"start": "2026-03-01"}),
            Component(org_id=org_id, kind="asset", key="a", parent=gone, config={"enabled": False}),
            Component(org_id=org_id, kind="source", key=DemoMonthlySource.key),
        ]
        with Session(engine, expire_on_commit=False) as session:
            session.add_all(rows)
            session.commit()
        return rows

    def test_each_outline_tells_what_reading_the_row_tells(self, component_db: Engine, installed: None):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        rows = self._rows(component_db, _ORG)
        live, twin, gone, owned, _, stray, orphan, hidden = rows

        outlines = {outline.id: outline for outline in store.components.outlines(_ORG)}

        assert outlines == {
            row.id: ComponentOutline(
                row.id,
                row.kind,
                row.parent_id,
                row.enabled,
                store.components.read(row).status,
                key=row.key,
                source_key=row.identity.source_key,
                name=row.name,
                start=row.start,
            )
            for row in rows
        }
        assert {outlines[row.id].status for row in (live, twin, owned)} == {ComponentStatus.OK}
        assert {outlines[row.id].status for row in (gone, stray, orphan)} == {ComponentStatus.MISSING}
        assert outlines[hidden.id].status is ComponentStatus.DISABLED
        assert [row.key for row in rows if not outlines[row.id].enabled] == [DemoSource.key, "a"]
        assert outlines[owned.id].parent_id == live.id
        assert (outlines[owned.id].qualified_key, outlines[owned.id].start) == ("demo_source.a", dt.date(2026, 1, 1))
        assert outlines[stray.id].start == dt.date(2026, 3, 1)

    def test_kinds_keep_those_kinds_alone(self, component_db: Engine, installed: None):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        rows = self._rows(component_db, _ORG)

        outlines = store.components.outlines(_ORG, kinds=["source"])

        assert sorted(outline.id for outline in outlines) == sorted(row.id for row in rows if row.kind == "source")

    def test_the_catalog_resolves_each_definition_once(self, component_db: Engine, monkeypatch: pytest.MonkeyPatch):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        with Session(component_db) as session:
            for _ in range(3):
                source = Component(org_id=_ORG, kind="source", key=DemoSource.key)
                session.add_all([source, Component(org_id=_ORG, kind="asset", key="a", parent=source)])
            session.commit()
        resolved: list[str] = []
        lookup = il.Catalog.get

        def _get(catalog: il.Catalog, key: str) -> Any:
            resolved.append(key)
            return lookup(catalog, key)

        monkeypatch.setattr(il.Catalog, "get", _get)

        outlines = store.components.outlines(_ORG)

        assert len(outlines) == 6
        assert sorted(resolved) == ["demo_source", "demo_source.a"]

    def test_a_payload_that_does_not_decode_is_unreadable(self, component_db: Engine):
        catalog = il.Catalog(components={PublicToggleConnection.key: PublicToggleConnection.definition()})
        written = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=lambda b: b[::-1])
        row = written.components.create(
            _ORG, kind="connection", key=PublicToggleConnection.key, config={"api_key": "s3cret"}
        )

        def _wrong_key(_data: bytes) -> bytes:
            raise InvalidToken

        rotated = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=_wrong_key)

        assert [(outline.id, outline.status) for outline in written.components.outlines(_ORG)] == [
            (row.id, ComponentStatus.OK)
        ]
        assert [(outline.id, outline.status, outline.enabled) for outline in rotated.components.outlines(_ORG)] == [
            (row.id, ComponentStatus.UNREADABLE, True)
        ]

    def test_another_organisations_components_stay_out(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        self._rows(component_db, uuid4())

        assert store.components.outlines(_ORG) == []


class TestConfigWriteBack:
    """merge_config: the write-back primitive for operation config effects."""

    def test_merge_into_encrypted_payload(self, component_db: Engine):
        store = Store(catalog=il.Catalog(components={}), encrypt=lambda b: b[::-1], decrypt=lambda b: b[::-1])
        row = store.components.create(
            _ORG, kind="connection", key="conn", name="C", config={"token": "old", "region": "eu"}
        )

        updated = store.components.merge_config(row.id, {"token": "new"})

        assert updated.encrypted is True
        assert updated.config is None
        assert store.components.read(updated).config == {"token": "new", "region": "eu"}

    def test_merge_preserves_plaintext_opt_in(self, store: Store):
        row = store.components.create(_ORG, kind="connection", key="conn", name="C", config={}, encrypted=False)

        updated = store.components.merge_config(row.id, {"token": "new"})

        assert updated.encrypted is False
        assert store.components.read(updated).config == {"token": "new"}

    def test_merge_missing_component(self, store: Store):
        with pytest.raises(NotFoundError):
            store.components.merge_config(uuid4(), {"token": "new"})


class TestStampState:
    def test_stamps_iso_timestamps(self, store: Store):
        import datetime as dt

        row = store.components.create(_ORG, kind="connection", key="conn", name="C", config={}, encrypted=False)
        moment = dt.datetime(2026, 8, 27, 12, 0, tzinfo=dt.UTC)

        updated = store.components.stamp_state(row.id, refreshed_at=moment, error=None)

        assert updated.state == {"refreshed_at": "2026-08-27T12:00:00+00:00", "error": None}

    def test_stamp_missing_component(self, store: Store):
        with pytest.raises(NotFoundError):
            store.components.stamp_state(uuid4(), refreshed_at=None)


class TestJobReschedule:
    """Editing a job's spec drops its cached schedule so the scheduler re-derives it."""

    _CONFIG: ClassVar[dict[str, object]] = {"cron": "0 0 * * *", "enabled": True}
    _STATE: ClassVar[dict[str, str]] = {
        "next_run_at": "2026-09-04T00:00:00+00:00",
        "last_run_at": "2026-09-03T00:00:00+00:00",
    }

    def _job(self, store: Store) -> Component:
        row = store.components.create(_ORG, kind="job", key="cron_job", name="J", config=dict(self._CONFIG))
        return store.components.stamp_state(row.id, **self._STATE)

    def test_config_change_clears_next_run_at_and_keeps_last_run_at(self, store: Store):
        job = self._job(store)
        updated = store.components.update(job.id, config={**self._CONFIG, "timezone": "Europe/Berlin"})
        assert updated.state == {"next_run_at": None, "last_run_at": self._STATE["last_run_at"]}

    def test_identical_config_keeps_schedule(self, store: Store):
        job = self._job(store)
        updated = store.components.update(job.id, config=dict(self._CONFIG))
        assert updated.state == self._STATE

    def test_rename_keeps_schedule(self, store: Store):
        job = self._job(store)
        updated = store.components.update(job.id, name="renamed")
        assert updated.state == self._STATE

    def test_non_job_config_change_leaves_state_alone(self, store: Store):
        row = store.components.create(_ORG, kind="connection", key="conn", name="C", config={"a": 1}, encrypted=False)
        store.components.stamp_state(row.id, refreshed_at="2026-09-03T00:00:00+00:00")
        updated = store.components.update(row.id, config={"a": 2}, encrypted=False)
        assert updated.state == {"refreshed_at": "2026-09-03T00:00:00+00:00"}


class TestUpdatedAt:
    def test_update_refreshes_updated_at(self, store: Store):
        assert table_of(Component).c.updated_at.onupdate is not None
        row = store.components.create(_ORG, kind="job", key="cron_job", name="J", config={"cron": "0 0 * * *"})
        updated = store.components.update(row.id, name="renamed")
        assert updated.updated_at is not None
        assert updated.created_at is not None
        assert updated.updated_at >= updated.created_at


class TestPublicConfig:
    """The ``x-public`` subset a collection response may disclose."""

    def test_public_subset_disclosed_from_encrypted_payload(self, component_db: Engine):
        catalog = il.Catalog(components={PublicToggleConnection.key: PublicToggleConnection.definition()})
        store = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=lambda b: b[::-1])
        row = store.components.create(
            _ORG,
            kind="connection",
            key=PublicToggleConnection.key,
            config={"api_key": "s3cret", "auto_renew": False},
        )

        assert store.components.read(row).public_config == {"auto_renew": False}

    def test_a_schema_without_public_fields_discloses_nothing(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = store.components.create(_ORG, kind="source", key="demo_source")

        assert store.components.read(row).public_config == {}

    def test_a_drifted_key_discloses_nothing(self, component_db: Engine):
        store = Store(catalog=il.Catalog(components={}), encrypt=lambda b: b[::-1], decrypt=lambda b: b[::-1])
        row = store.components.create(_ORG, kind="connection", key="gone", config={"token": "s3cret"})

        assert store.components.read(row).public_config == {}

    def test_a_drifted_source_key_discloses_nothing(self, component_db: Engine):
        writer = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = writer.components.create(_ORG, kind="source", key="demo_source")
        reader = Store(catalog=il.Catalog(components={}))

        assert reader.components.read(row).public_config == {}


class TestHydrateUnreadable:
    """Hydrating an unreadable row fails as a decryption error, not as drift."""

    def test_load_raises_hydration_error_not_drift(self, component_db: Engine):
        catalog = il.Catalog(components={PublicToggleConnection.key: PublicToggleConnection.definition()})
        written = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=lambda b: b[::-1])
        row = written.components.create(
            _ORG, kind="connection", key=PublicToggleConnection.key, config={"api_key": "s3cret"}
        )

        def _wrong_key(_data: bytes) -> bytes:
            raise InvalidToken

        rotated = Store(catalog=catalog, encrypt=lambda b: b[::-1], decrypt=_wrong_key)
        with pytest.raises(HydrationError, match="Failed to decrypt"):
            rotated.components.load(row.id)


class TestMissingComponents:
    """Every id-addressed operation names what it could not find."""

    def test_update_raises(self, store: Store):
        missing = uuid4()

        with pytest.raises(NotFoundError, match=f"Component {missing} not found"):
            store.components.update(missing, name="x")

    def test_delete_raises(self, store: Store):
        missing = uuid4()

        with pytest.raises(NotFoundError, match=f"Component {missing} not found"):
            store.components.delete(missing)

    def test_load_raises(self, store: Store):
        missing = uuid4()

        with pytest.raises(NotFoundError, match=f"Component {missing} not found"):
            store.components.load(missing)


class TestUpdateChildren:
    """Only a source has children to update."""

    def test_children_on_a_childless_kind_is_refused(self, store: Store):
        row = store.components.create(_ORG, kind="destination", key="dest")

        with pytest.raises(ConfigError, match="Components of kind 'destination' have no children"):
            store.components.update(row.id, children=["a"])

    def test_a_source_accepts_a_child_selection(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = store.components.create(_ORG, kind="source", key="demo_source", children=["a", "b"])

        store.components.update(row.id, children=["a"])

        with Session(component_db) as session:
            children = session.exec(select(Component).where(Component.parent_id == row.id)).all()
        assert [child.key for child in children] == ["a"]


class TestLoadDrift:
    """Hydration fails closed, with the remedy the failure implies.

    Drift is produced the way it arises in practice: the row is written by a
    store whose catalog lists the key, then read by one whose catalog does
    not — ``create`` itself rejects an unknown key. The class is still
    importable, so the status is ``disabled`` rather than ``missing``.
    """

    def test_a_drifted_key_raises_component_drift(self, component_db: Engine):
        writer = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = writer.components.create(_ORG, kind="source", key="demo_source")
        reader = Store(catalog=il.Catalog(components={}))

        with pytest.raises(ComponentDriftError, match="does not resolve"):
            reader.components.load(row.id)

    def test_an_unreadable_payload_raises_hydration_error(self, component_db: Engine):
        # A different remedy from drift: the config needs re-entering or re-keying.
        catalog = il.Catalog(components={PublicToggleConnection.key: PublicToggleConnection.definition()})
        writer = Store(catalog=catalog, encrypt=lambda b: b, decrypt=lambda b: b)
        row = writer.components.create(
            _ORG, kind="connection", key=PublicToggleConnection.key, config={"api_key": "s3cret"}
        )

        def broken_decrypt(payload: bytes) -> bytes:
            raise InvalidToken

        reader = Store(catalog=catalog, encrypt=lambda b: b, decrypt=broken_decrypt)

        with pytest.raises(HydrationError, match="Failed to decrypt"):
            reader.components.load(row.id)

    def test_an_asset_the_source_no_longer_declares_raises(self, component_db: Engine):
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        source = store.components.create(_ORG, kind="source", key="demo_source", children=["a"])
        with Session(component_db) as session:
            orphan = Component(org_id=_ORG, kind="asset", key="not_declared", parent_id=source.id)
            session.add(orphan)
            session.commit()
            orphan_id = orphan.id

        with pytest.raises(ComponentDriftError, match="is no longer declared by source"):
            store.components.load(orphan_id)

    def test_a_child_the_class_dropped_drifts_the_whole_source(self, component_db: Engine):
        # The dropped child's own relation rows are declared by the class it
        # fell out of, so reading them would report this drift as an
        # undeclared relation name on the child.
        writer = Store(catalog=il.Catalog.from_assets([WireUpSource]))
        source = writer.components.create(_ORG, kind="source", key="wire_up_source")
        assert sorted(child.key for child in source.children) == ["rows", "totals"]
        reader = Store(catalog=il.Catalog.from_assets([WireUpNarrowedSource]))

        with pytest.raises(ComponentDriftError, match=r"Asset 'totals' .* is no longer declared by source"):
            reader.components.load(source.id)


class TestEnsureChildrenDrift:
    """A source whose key no longer resolves cannot have its children reconciled."""

    def test_a_drifted_source_key_raises(self, component_db: Engine):
        writer = Store(catalog=il.Catalog.from_assets([DemoSource]))
        row = writer.components.create(_ORG, kind="source", key="demo_source")
        reader = Store(catalog=il.Catalog(components={}))

        with pytest.raises(CatalogKeyError, match="Unknown source key: demo_source"):
            reader.components.update(row.id, children=["a"])


class HourlySource(il.Source):
    """Source with an hourly asset beside an unpartitioned one."""

    @il.asset(partitioning=il.TimePartitionConfig(column="date", granularity=TimeGranularity.HOUR))
    def clicks(self) -> list[dict]:
        return []

    @il.asset
    def accounts(self) -> list[dict]:
        return []


def _assets(store: Store) -> list[Component]:
    """The organisation's asset rows, their parents loaded.

    Args:
        store: The store holding them.

    Returns:
        The rows.
    """
    return store.components.list(_ORG, ComponentQuery(kind=["asset"], roots_only=False, limit=None)).items


class TestAssetPartitionings:
    """Every partitioned asset row resolves its catalog partitioning."""

    def test_owned_and_standalone_assets_resolve_their_partitioning(self, component_db: Engine) -> None:
        store = Store(catalog=il.Catalog.from_assets([DemoSource, DemoMonthlySource, HourlySource, demo_asset]))
        daily = store.components.create(_ORG, kind="source", key="demo_source")
        monthly = store.components.create(_ORG, kind="source", key="demo_monthly_source")
        hourly = store.components.create(_ORG, kind="source", key="hourly_source")
        standalone = store.components.create(_ORG, kind="asset", key="demo_asset")

        day = il.TimePartitionConfig(column="date")
        assert store.components.asset_partitionings(_assets(store)) == {
            **{child.id: day for child in daily.children},
            monthly.children[0].id: il.TimePartitionConfig(column="date", granularity=TimeGranularity.MONTH),
            next(child for child in hourly.children if child.key == "clicks").id: il.TimePartitionConfig(
                column="date", granularity=TimeGranularity.HOUR
            ),
            standalone.id: day,
        }

    def test_a_drifted_asset_is_skipped(self, component_db: Engine) -> None:
        store = Store(catalog=il.Catalog.from_assets([DemoSource, demo_asset]))
        daily = store.components.create(_ORG, kind="source", key="demo_source")
        # A key the source does not declare must not fall back to the standalone asset of that key.
        with Session(component_db) as session:
            session.add(Component(org_id=_ORG, kind="asset", key="demo_asset", parent_id=daily.id))
            session.commit()

        assert set(store.components.asset_partitionings(_assets(store))) == {child.id for child in daily.children}

    def test_the_assets_of_one_definition_share_one_partitioning(self, component_db: Engine) -> None:
        store = Store(catalog=il.Catalog.from_assets([DemoSource]))
        first = store.components.create(_ORG, kind="source", key="demo_source", config={"dataset": "first"})
        second = store.components.create(_ORG, kind="source", key="demo_source", config={"dataset": "second"})

        partitionings = store.components.asset_partitionings(_assets(store))

        first_a = next(child.id for child in first.children if child.key == "a")
        second_a = next(child.id for child in second.children if child.key == "a")
        assert partitionings[first_a] is partitionings[second_a]


class TestLockDue:
    """Rows whose state instant has come, most overdue first, never-scheduled last."""

    @staticmethod
    def _job(store: Store, *, due: dt.datetime | None, enabled: bool = True, key: str = "cron_job") -> UUID:
        job = store.components.create(_ORG, kind="job", key=key, config={"enabled": enabled})
        if due is not None:
            store.components.stamp_state(job.id, next_run_at=due)
        return job.id

    def test_due_and_unscheduled_rows_are_locked_most_overdue_first(self, store: Store):
        now = dt.datetime(2026, 10, 5, 12, tzinfo=dt.UTC)
        unscheduled = self._job(store, due=None)
        late = self._job(store, due=now - dt.timedelta(hours=2))
        just_due = self._job(store, due=now)
        self._job(store, due=now + dt.timedelta(minutes=1))

        with store.transaction():
            rows = store.components.lock_due("job", "next_run_at", now=now, limit=10)

        assert [row.id for row in rows] == [late, just_due, unscheduled]

    def test_the_limit_and_the_filters_narrow_the_rows(self, store: Store):
        now = dt.datetime(2026, 10, 5, 12, tzinfo=dt.UTC)
        oldest = self._job(store, due=now - dt.timedelta(hours=3))
        self._job(store, due=now - dt.timedelta(hours=2), enabled=False)

        def due(**filters: Any) -> list[UUID]:
            return [row.id for row in store.components.lock_due("job", "next_run_at", now=now, **filters)]

        assert due(limit=1) == [oldest]
        assert due(limit=10, enabled_only=True) == [oldest]
        assert due(limit=10, keys=["other_job"]) == []


class TestJobPartitionGranularities:
    """Each job's targets resolve to the granularities they declare, in three queries."""

    @staticmethod
    def _store(*sources: type[il.Source]) -> Store:
        return Store(catalog=il.Catalog.from_assets([*sources]))

    def test_a_job_with_no_targets_declares_none(self, component_db: Engine):
        store = self._store(DemoSource)
        job = store.components.create(_ORG, kind="job", key="cron_job")

        assert store.components.job_partition_granularities([job.id]) == {job.id: set()}

    def test_a_source_target_contributes_its_assets_granularities(self, component_db: Engine):
        store = self._store(DemoSource)
        source = store.components.create(_ORG, kind="source", key="demo_source")
        job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.id]})

        assert store.components.job_partition_granularities([job.id]) == {job.id: {TimeGranularity.DAY}}

    def test_an_asset_target_contributes_its_own(self, component_db: Engine):
        store = self._store(DemoSource)
        source = store.components.create(_ORG, kind="source", key="demo_source", children=["a"])
        job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.children[0].id]})

        assert store.components.job_partition_granularities([job.id]) == {job.id: {TimeGranularity.DAY}}

    def test_disagreeing_targets_read_as_more_than_one(self, component_db: Engine):
        store = self._store(DemoSource, DemoMonthlySource)
        daily = store.components.create(_ORG, kind="source", key="demo_source")
        monthly = store.components.create(_ORG, kind="source", key="demo_monthly_source")
        job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [daily.id, monthly.id]})

        granularities = store.components.job_partition_granularities([job.id])

        assert granularities == {job.id: {TimeGranularity.DAY, TimeGranularity.MONTH}}

    def test_a_snapshot_contributes_no_granularity(self, component_db: Engine):
        store = self._store(DemoSource, EntitiesSource)
        daily = store.components.create(_ORG, kind="source", key="demo_source")
        entities = store.components.create(_ORG, kind="source", key="entities_source")
        mixed = store.components.create(
            _ORG, kind="job", key="cron_job", relations={"targets": [daily.id, entities.id]}
        )
        alone = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [entities.id]})

        granularities = store.components.job_partition_granularities([mixed.id, alone.id])

        assert granularities == {mixed.id: {TimeGranularity.DAY}, alone.id: set()}

    def test_a_drifted_target_contributes_nothing(self, component_db: Engine):
        # Drift is the run path's problem, not the scheduler's.
        writer = self._store(DemoSource)
        source = writer.components.create(_ORG, kind="source", key="demo_source")
        job = writer.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.id]})

        assert self._store().components.job_partition_granularities([job.id]) == {job.id: set()}

    def test_the_query_count_does_not_grow_with_jobs_or_targets(self, component_db: Engine):
        store = self._store(DemoSource, DemoMonthlySource)
        monthly = store.components.create(_ORG, kind="source", key="demo_monthly_source")
        jobs = []
        for i in range(3):
            source = store.components.create(
                _ORG, kind="source", key="demo_source", children=["a", "b"], config={"dataset": f"demo_{i}"}
            )
            asset_ids = [child.id for child in source.children]
            jobs.append(store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": asset_ids}))
        jobs.append(store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [monthly.id]}))
        statements: list[str] = []
        event.listen(component_db, "before_cursor_execute", lambda *args: statements.append(args[2]))

        granularities = store.components.job_partition_granularities([job.id for job in jobs])

        assert granularities == {
            **{job.id: {TimeGranularity.DAY} for job in jobs[:3]},
            jobs[3].id: {TimeGranularity.MONTH},
        }
        assert len(statements) == 3

    def test_no_jobs_reads_nothing(self, component_db: Engine):
        statements: list[str] = []
        event.listen(component_db, "before_cursor_execute", lambda *args: statements.append(args[2]))

        assert self._store().components.job_partition_granularities([]) == {}
        assert statements == []
