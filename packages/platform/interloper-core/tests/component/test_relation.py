"""Tests for the relation primitive (``interloper.component.relation``)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

import interloper as il
from interloper.component.relation import ANY_SOURCE, UPSTREAM, ComponentIdentity, Relation
from tests.conftest import LazyCollection


class Conn(il.Connection):
    """A connection class for shorthand tests."""


class Shop(il.Source):
    """Source of orders and refunds."""

    class Orders(il.Asset):
        """One order row."""

    class Refunds(il.Asset):
        """One refund row."""


class Crm(il.Source):
    """Second source of orders."""

    class Orders(il.Asset):
        """One order row."""


class Finance(il.Source):
    """Source whose revenue reads the orders of any source, so it carries the upstream relation."""

    class Costs(il.Asset):
        """One cost row."""

    class Revenue(il.Asset):
        """Revenue over every orders asset."""

        orders: list[il.Asset] = il.Relation("asset", "*.orders", many=True, optional=True)


class Ledger(il.Source):
    """Source of debits and credits, and a balance over them."""

    class Debits(il.Asset):
        """One debit row."""

    class Credits(il.Asset):
        """One credit row."""

    class Balance(il.Asset):
        """The balance over the ledger's rows."""


class Orders(il.Asset):
    """An orders asset no source owns."""


class Refunds(il.Asset):
    """A refunds asset no source owns."""


class Report(il.Asset):
    """A report no source owns."""


class TestComponentIdentity:
    def test_resolve_bare_key_uses_own_source(self) -> None:
        assert ComponentIdentity.resolve("orders", own_source_key="shop") == ComponentIdentity("shop", "orders")

    def test_resolve_qualified_key(self) -> None:
        assert ComponentIdentity.resolve("shop.orders", own_source_key="other") == ComponentIdentity("shop", "orders")

    def test_resolve_wildcard(self) -> None:
        resolved = ComponentIdentity.resolve("*.campaigns", own_source_key="x")
        assert resolved == ComponentIdentity(ANY_SOURCE, "campaigns")

    def test_satisfies_exact_qualified(self) -> None:
        assert ComponentIdentity("shop", "orders").satisfies("shop.orders", own_source_key=None)
        assert not ComponentIdentity("shop", "orders").satisfies("shop.items", own_source_key=None)

    def test_satisfies_wildcard_matches_any_source(self) -> None:
        assert ComponentIdentity("fb", "campaigns").satisfies("*.campaigns", own_source_key="matcher")
        assert not ComponentIdentity("fb", "ads").satisfies("*.campaigns", own_source_key="matcher")

    def test_satisfies_wildcard_requires_a_source(self) -> None:
        assert ComponentIdentity("tt", "campaigns").satisfies("*.campaigns", own_source_key="fb")
        assert not ComponentIdentity(None, "campaigns").satisfies("*.campaigns", own_source_key="fb")

    def test_satisfies_bare_key_for_non_asset(self) -> None:
        assert ComponentIdentity(None, "bigquery_destination").satisfies("bigquery_destination", own_source_key=None)

    def test_str(self) -> None:
        assert str(ComponentIdentity("shop", "orders")) == "shop.orders"
        assert str(ComponentIdentity(None, "bq")) == "bq"


class TestRelation:
    def test_class_shorthand_sets_kind_key_and_target(self) -> None:
        relation = Relation(Conn)
        assert relation.kind == "connection"
        assert relation.key == "conn"
        assert relation.target is Conn

    def test_string_form(self) -> None:
        relation = Relation("asset", "*.campaigns", many=True)
        assert relation.kinds == ["asset"]
        assert relation.keys == ["*.campaigns"]
        assert relation.many is True

    def test_misspelled_keyword_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="manny"):
            Relation("asset", "campaigns", manny=True)

    def test_list_kinds_and_keys(self) -> None:
        relation = Relation(["source", "asset"], ["a", "b"])
        assert relation.kinds == ["source", "asset"]
        assert relation.keys == ["a", "b"]

    def test_accepts_checks_kind(self) -> None:
        relation = Relation("destination")
        owner = ComponentIdentity(None, "shop")
        assert relation.accepts("destination", ComponentIdentity(None, "bq"), owner=owner)
        assert not relation.accepts("connection", ComponentIdentity(None, "bq"), owner=owner)

    def test_accepts_empty_key_takes_any_key_of_the_kind(self) -> None:
        relation = Relation("destination")
        assert relation.accepts("destination", ComponentIdentity(None, "anything"), owner=ComponentIdentity(None, "s"))

    def test_accepts_any_listed_key(self) -> None:
        relation = Relation("destination", ["bq", "gcs"])
        owner = ComponentIdentity(None, "shop")
        assert relation.accepts("destination", ComponentIdentity(None, "gcs"), owner=owner)
        assert not relation.accepts("destination", ComponentIdentity(None, "s3"), owner=owner)

    def test_accepts_bare_asset_key_means_owner_source(self) -> None:
        relation = Relation("asset", "campaigns")
        owner = ComponentIdentity("fb", "stats")
        assert relation.accepts("asset", ComponentIdentity("fb", "campaigns"), owner=owner)
        assert not relation.accepts("asset", ComponentIdentity("tt", "campaigns"), owner=owner)

    def test_has_fallback_and_fallback(self) -> None:
        class Cfg(il.Config):
            threshold: int = il.InputField(default=1)

        assert Relation(Cfg).has_fallback is True
        assert isinstance(Relation(Cfg).fallback(), Cfg)
        assert Relation("destination", many=True).has_fallback is False

    def test_a_settings_target_always_fills_itself(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("token", raising=False)
        monkeypatch.delenv("TOKEN", raising=False)

        class Needy(il.Config):
            token: str = il.InputField()

        # A resource reads its required fields from the environment, so it is
        # the read that fails, not the build.
        assert Relation(Needy).has_fallback is True
        with pytest.raises(ValidationError):
            Relation(Needy).fallback()

    def test_a_required_field_on_a_plain_component_keeps_it_unfillable(self) -> None:
        class Needy(il.MemoryDestination):
            bucket: str

        assert Relation(Needy).has_fallback is False
        assert Relation(Needy).fallback() is None
        assert Relation(Needy, default=lambda: Needy(bucket="b")).has_fallback is True

    def test_target_is_the_class_of_the_shorthand_and_nothing_else(self) -> None:
        assert Relation(Conn).target is Conn
        assert Relation("connection", "conn").target is None
        with pytest.raises(ValidationError):
            Relation("connection", "conn", target=Conn)

    def test_name_is_stamped_not_passed(self) -> None:
        with pytest.raises(TypeError, match="stamped from the attribute"):
            Relation(Conn, name="conn")

    def test_dump_excludes_target_and_default(self) -> None:
        dumped = Relation(Conn, default=Conn).model_dump(mode="json")
        assert dumped == {
            "kind": "connection",
            "key": "conn",
            "many": False,
            "optional": False,
            "on_delete": "block",
            "name": "",
        }


class TestDescriptor:
    def test_class_access_returns_the_relation_itself(self) -> None:
        """A relation is its own descriptor; a component's ``_collect()`` stamps its name, not the descriptor."""

        class Owner:
            conn: Conn = Relation(Conn)

        assert isinstance(Owner.conn, Relation)
        assert Owner.conn.name == ""

    def test_instance_access_returns_what_the_relation_resolves_to(self) -> None:
        """An instance reads its own binding, else the relation's fallback."""
        connection = Conn()

        class Owner(il.Source):
            """Source declaring the relation as a plain attribute."""

            conn: Conn = Relation(Conn)

        assert Owner(conn=connection).conn is connection
        unbound = Owner()
        assert unbound.bound("conn") is None
        assert isinstance(unbound.conn, Conn)


class TestMatches:
    def test_a_relation_is_automatic_when_it_declares_asset_keys(self) -> None:
        assert Relation("asset", "shop.orders").automatic
        assert not Relation("asset").automatic
        assert not Relation("connection", "shop_connection").automatic

    def test_a_qualified_key_matches_that_asset_in_every_source_of_that_key(self) -> None:
        shop_one, shop_two, crm, finance = Shop(), Shop(), Crm(), Finance()
        collection = il.Collection(shop_one, crm, shop_two, finance)
        matched = Relation("asset", "shop.orders", many=True).matches(finance.revenue, collection)
        assert [member.id for member in matched] == [shop_one.orders.id, shop_two.orders.id]

    def test_a_wildcard_matches_the_key_in_any_source_but_never_a_sourceless_asset(self) -> None:
        class Orders(il.Asset):
            """An orders asset no source owns."""

        shop_one, shop_two, crm, finance = Shop(), Shop(), Crm(), Finance()
        collection = il.Collection(shop_one, Orders(), crm, shop_two, finance)
        matched = Relation("asset", "*.orders", many=True).matches(finance.revenue, collection)
        assert [member.id for member in matched] == [shop_one.orders.id, crm.orders.id, shop_two.orders.id]

    def test_a_bare_key_matches_only_siblings(self) -> None:
        finance_one, finance_two = Finance(), Finance()
        finance_one.bind(UPSTREAM, finance_two)
        matched = Relation("asset", "costs").matches(finance_one.revenue, il.Collection(finance_two, finance_one))
        assert [member.id for member in matched] == [finance_one.costs.id]

    def test_a_relation_without_keys_matches_nothing(self) -> None:
        shop_one, shop_two = Shop(), Shop()
        assert Relation("asset").matches(shop_one.refunds, il.Collection(shop_one, shop_two)) == []

    def test_an_owner_never_matches_itself(self) -> None:
        shop_one, shop_two = Shop(), Shop()
        collection = il.Collection(shop_one, shop_two)
        matched = Relation("asset", "shop.orders", many=True).matches(shop_one.orders, collection)
        assert [member.id for member in matched] == [shop_two.orders.id]

    def test_disabled_assets_match(self) -> None:
        shop, finance = Shop(enabled=False), Finance()
        matched = Relation("asset", "*.orders", many=True).matches(finance.revenue, il.Collection(shop, finance))
        assert not shop.orders.enabled
        assert [member.id for member in matched] == [shop.orders.id]

    def test_matches_read_refs_without_building(self) -> None:
        shop_one, shop_two, finance = Shop(), Shop(), Finance()
        lazy = LazyCollection(shop_one, shop_two, finance)
        owner = lazy.get(finance.revenue.id)
        assert owner is not None

        relation = Relation("asset", "shop.orders", many=True)

        matched = relation.matches(owner, lazy)

        assert all(isinstance(member, il.ComponentRef) for member in matched)
        assert [member.id for member in matched] == [shop_one.orders.id, shop_two.orders.id]
        finance.bind(UPSTREAM, shop_one)
        assert [member.id for member in relation.matches(owner, lazy)] == [shop_one.orders.id]
        assert lazy.loads == []

    def test_fills_runs_once_per_distinct_identity_a_declared_key_names(self, monkeypatch: pytest.MonkeyPatch) -> None:
        identities: list[ComponentIdentity] = []
        fills = Relation._fills

        def counted(relation: Relation, owner: ComponentIdentity, identity: ComponentIdentity) -> bool:
            identities.append(identity)
            return fills(relation, owner, identity)

        monkeypatch.setattr(Relation, "_fills", counted)
        collection = il.Collection(*(Shop() for _ in range(10)), Crm())
        matched = Relation("asset", "*.orders", many=True).matches(Finance().revenue, collection)

        assert len(matched) == 11
        assert identities == [ComponentIdentity("shop", "orders"), ComponentIdentity("crm", "orders")]

    def test_narrowing_reads_the_asset_then_its_source(self) -> None:
        shop_one, shop_two, crm, finance = Shop(), Shop(), Crm(), Finance()
        collection = il.Collection(shop_one, shop_two, crm, finance)
        relation = Finance.Revenue.relations["orders"]

        def matched() -> list[str]:
            return [member.id for member in relation.matches(finance.revenue, collection)]

        assert matched() == [shop_one.orders.id, shop_two.orders.id, crm.orders.id]
        finance.bind(UPSTREAM, shop_one)
        assert matched() == [shop_one.orders.id]
        finance.revenue.bind(UPSTREAM, crm)
        assert matched() == [crm.orders.id]

    def test_narrowing_never_drops_siblings(self) -> None:
        finance_one, finance_two, crm = Finance(), Finance(), Crm()
        finance_one.bind(UPSTREAM, crm)
        collection = il.Collection(finance_one, finance_two, crm)
        matched = Relation("asset", "*.costs", many=True).matches(finance_one.revenue, collection)
        assert [member.id for member in matched] == [finance_one.costs.id]

    def test_a_qualified_key_naming_the_owners_own_source_matches_its_sibling_only(self) -> None:
        shop_one, shop_two = Shop(), Shop()
        matched = Relation("asset", "shop.orders").matches(shop_two.refunds, il.Collection(shop_one, shop_two))
        assert [member.id for member in matched] == [shop_two.orders.id]

    def test_a_wired_relation_matches_its_sibling_over_refs(self) -> None:
        shop_one, shop_two = Shop(), Shop()
        lazy = LazyCollection(shop_one, shop_two)
        owner = lazy.get(shop_one.refunds.id)
        assert owner is not None

        matched = Relation("asset", "shop.orders").matches(owner, lazy)

        assert [member.id for member in matched] == [shop_one.orders.id]
        assert all(isinstance(member, il.ComponentRef) for member in matched)
        assert lazy.loads == []

    def test_a_relation_naming_a_sibling_and_another_source_matches_the_sibling_only(self) -> None:
        shop, finance = Shop(), Finance()
        relation = Relation("asset", ["costs", "shop.orders"], many=True)
        matched = relation.matches(finance.revenue, il.Collection(shop, finance))
        assert [member.id for member in matched] == [finance.costs.id]

    def test_the_last_key_naming_a_sibling_wins(self) -> None:
        ledger = Ledger()
        matched = Relation("asset", ["debits", "credits"], many=True).matches(ledger.balance, il.Collection(ledger))
        assert [member.id for member in matched] == [ledger.credits.id]

    def test_the_wiring_reads_the_siblings_the_instance_holds(self) -> None:
        ledger = Ledger(assets=[Ledger.Debits(), Ledger.Balance()])
        relation = Relation("asset", ["debits", "ledger.credits"], many=True)
        matched = relation.matches(ledger.balance, il.Collection(ledger, Ledger()))
        assert [member.id for member in matched] == [ledger.debits.id]

    def test_a_parentless_asset_is_never_wired(self) -> None:
        orders, refunds, report = Orders(), Refunds(), Report()
        relation = Relation("asset", ["orders", "refunds"], many=True)
        matched = relation.matches(report, il.Collection(orders, refunds, report))
        assert [member.id for member in matched] == [orders.id, refunds.id]

    def test_sibling_key_is_the_last_key_naming_another_asset_of_the_owners_source(self) -> None:
        owner = ComponentIdentity("ledger", "balance")
        siblings = {"debits", "credits", "balance"}
        assert Relation("asset", ["debits", "ledger.credits"]).sibling_key(owner, siblings) == "credits"
        assert Relation("asset", ["credits", "*.debits"]).sibling_key(owner, siblings) == "credits"
        assert Relation("asset", ["balance", "shop.orders"]).sibling_key(owner, siblings) is None
        assert Relation("asset", "refunds").sibling_key(owner, siblings) is None
        assert Relation("source", "debits").sibling_key(owner, siblings) is None
        assert Relation("asset", "debits").sibling_key(ComponentIdentity(None, "balance"), {"debits"}) is None


class TestUpstreamSourceRelation:
    def test_other_sources_names_the_sources_outside_the_owner(self) -> None:
        relation = Relation("asset", ["shop.orders", "orders", "*.refunds"])
        assert relation.other_sources("finance") == {"shop", ANY_SOURCE}
        assert Relation("asset", ["finance.orders", "orders"]).other_sources("finance") == frozenset()
        assert Relation("asset").other_sources("finance") == frozenset()

    def test_upstream_source_relation_accepts_the_sources_the_relations_read(self) -> None:
        upstream = Relation.upstream_source_relation(
            [Relation("asset", "shop.orders"), Relation("asset", "refunds")], "finance"
        )
        assert upstream is not None
        assert (upstream.name, upstream.kinds, upstream.keys) == (UPSTREAM, ["source"], ["shop"])
        assert (upstream.many, upstream.optional, upstream.on_delete) == (True, True, "block")

    def test_a_wildcard_lets_it_accept_any_source(self) -> None:
        upstream = Relation.upstream_source_relation([Relation("asset", "*.campaigns", many=True)], "rollup")
        assert upstream is not None and upstream.keys == []

    def test_relations_reading_nothing_outside_carry_none(self) -> None:
        assert Relation.upstream_source_relation([Relation("asset", "refunds")], "finance") is None

    def test_only_relations_accepting_assets_count(self) -> None:
        assert Relation.upstream_source_relation([Relation("connection", "shop_connection")], "finance") is None
