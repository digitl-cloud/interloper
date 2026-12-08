"""Tests for ``interloper.component.base``."""

from __future__ import annotations

import datetime as dt
from enum import StrEnum
from typing import Any, ClassVar

import pytest
from pydantic import Field, ValidationError

import interloper as il
from interloper.component.base import (
    Component,
    ComponentDefinition,
    _adopt_kind,
)
from interloper.errors import ConfigError
from interloper.serializable import SerializationContext, Spec
from tests.conftest import LazyCollection

# -- Fixtures ------------------------------------------------------------------


class Mode(StrEnum):
    FAST = "fast"
    SLOW = "slow"


class FakeResource(il.Resource):
    """Resource fixture. Carries a scalar pair and an opaque dict field."""

    text: str = ""
    value: str = ""
    data: dict[str, Any] = Field(default_factory=dict)


class FakeComponent(Component):
    """Primary test component covering every serialization shape the base layer handles."""

    text: str = ""
    mode: Mode = Mode.FAST
    date: dt.date | None = None
    child: Component | None = None
    children: list[Component] | None = None
    resources: dict[str, Any] = Field(default_factory=dict)
    labels: list[str] = Field(default_factory=list)


class FakeOtherComponent(Component):
    """Second component class used to verify subclass identity through round-trips."""

    value: str = ""


class FakeKind(Component):
    """A satellite-style kind, subclassed to exercise anchor resolution."""

    sensitive: ClassVar[bool] = True


class FakeConcreteKind(FakeKind):
    """A concrete class of the fake kind (inherits kind ``fake_kind``)."""


# -- Identity and class metadata -----------------------------------------------


class TestIdentity:
    def test_key_auto_derived_from_class_name(self):
        assert FakeResource.key == "fake_resource"
        assert FakeComponent.key == "fake_component"
        assert FakeOtherComponent.key == "fake_other_component"

    def test_kind_set_on_direct_children_of_component(self):
        assert il.Resource.kind == "resource"
        assert FakeComponent.kind == "fake_component"
        assert FakeOtherComponent.kind == "fake_other_component"

    def test_kind_inherited_by_subclasses(self):
        # FakeResource extends Resource, not Component directly, so it
        # inherits its parent's kind rather than auto-deriving a new one.
        assert FakeResource.kind == il.Resource.kind

    def test_instance_id_auto_generated(self):
        resource = FakeResource()
        assert resource.id
        import uuid as _uuid

        assert str(_uuid.UUID(resource.id)) == resource.id  # one identity format: full UUID

    def test_instance_id_explicit_preserved(self):
        resource = FakeResource(id="explicit1")
        assert resource.id == "explicit1"

    def test_path_is_fully_qualified(self):
        resource = FakeResource()
        assert resource.path().endswith(".FakeResource")

    def test_str_format(self):
        resource = FakeResource(id="abcd1234")
        assert str(resource) == "FakeResource (key: fake_resource, id: abcd1234)"


class TestDiscriminator:
    """The config field marked ``discriminator=True`` identifies instances."""

    def test_none_declared_by_default(self):
        assert FakeComponent().discriminator is None

    def test_marked_field_discovered_and_value_exposed(self):
        class FakeDiscriminated(Component):
            account_id: str = il.InputField(default="", discriminator=True)

        assert FakeDiscriminated(account_id="42").discriminator == "42"
        # An empty value means "not discriminated" rather than an empty suffix.
        assert FakeDiscriminated().discriminator is None

    def test_multiple_marked_fields_rejected_at_class_definition(self):
        with pytest.raises(TypeError, match="multiple discriminator fields"):

            class FakeDoublyDiscriminated(Component):
                a: str = il.InputField(default="", discriminator=True)
                b: str = il.InputField(default="", discriminator=True)

    def test_discriminator_field_names_the_marked_field(self):
        class FakeDiscriminated(Component):
            account_id: str = il.InputField(default="", discriminator=True)

        assert FakeDiscriminated.discriminator_field() == "account_id"
        assert FakeComponent.discriminator_field() is None

    def test_public_fields_are_the_x_public_ones(self):
        class FakeAccount(Component):
            region: str = il.InputField(default="", json_schema_extra={"x-public": True})
            token: str = il.InputField(default="")

        assert FakeAccount.public_fields() == {"region"}
        assert FakeComponent.public_fields() == frozenset()

    def test_instance_name_is_the_discriminator(self):
        class FakeShop(Component):
            shop_id: str = il.InputField(default="", discriminator=True)

        # Falls back to the class label until a discriminator value is set.
        assert FakeShop().instance_name() == "Fake Shop"
        assert FakeShop(shop_id="99").instance_name() == "99"


class TestAnchor:
    def test_subclass_resolves_to_the_kind_declarer(self):
        assert FakeResource.anchor() is il.Resource
        assert FakeConcreteKind.anchor() is FakeKind

    def test_direct_declarer_is_its_own_anchor(self):
        assert il.Resource.anchor() is il.Resource
        assert FakeComponent.anchor() is FakeComponent


class TestKinds:
    """The framework's kinds are registered on package import."""

    def test_builtin_kinds_present(self):
        for kind in ("source", "asset", "destination", "resource", "connection", "config", "job"):
            assert kind in il.KINDS

    def test_workload_kinds(self):
        for kind in ("job", "source", "asset", "connection"):
            assert issubclass(il.KINDS[kind], il.Workload)
        for kind in ("asset", "connection"):
            assert issubclass(il.KINDS[kind], il.Operation)
        for kind in ("job", "source"):
            assert not issubclass(il.KINDS[kind], il.Operation)
        assert not issubclass(il.KINDS["destination"], il.Workload)

    def test_sensitive_follows_the_resource_subtree(self):
        assert il.KINDS["connection"].sensitive is True
        assert il.KINDS["config"].sensitive is True
        assert il.KINDS["source"].sensitive is False
        assert il.KINDS["job"].sensitive is False

    def test_unknown_kind_fails_loudly(self):
        assert il.KINDS.get("nope") is None
        with pytest.raises(KeyError, match="'nope' is not registered"):
            il.KINDS["nope"]

    def test_entry_point_adoption_anchors_the_kind(self):
        assert _adopt_kind("fake_concrete_kind", FakeConcreteKind) == ("fake_kind", FakeKind)

    def test_non_component_entry_is_rejected(self):
        with pytest.raises(TypeError, match="not a Component class"):
            _adopt_kind("bogus", object)


# -- Definition metadata -------------------------------------------------------


class TestDefinition:
    def test_definition_returns_component_definition(self):
        assert isinstance(FakeComponent.definition(), ComponentDefinition)

    def test_fetch_field_providers_are_validated_for_every_kind(self):
        class Needy(il.Asset):
            region: str = il.FetchField(provider="connection.regions", value_key="id")

        with pytest.raises(TypeError, match="references relation 'connection', which is not declared"):
            Needy.definition()

    def test_definition_fields_populated(self):
        defn = FakeComponent.definition()
        assert defn.kind == "fake_component"
        assert defn.key == "fake_component"
        assert defn.path.endswith(".FakeComponent")
        assert defn.name  # derived from class name

    def test_maturity_defaults_to_stable(self):
        assert FakeComponent.maturity is il.Maturity.STABLE
        assert FakeComponent.definition().maturity is il.Maturity.STABLE

    def test_maturity_declared_in_the_class_body_is_defined(self):
        class FakeAlphaComponent(Component):
            maturity = il.Maturity.ALPHA

        assert FakeAlphaComponent.definition().model_dump(mode="json")["maturity"] == "alpha"

    def test_maturity_is_inherited_by_subclasses(self):
        class FakeBetaComponent(Component):
            maturity = il.Maturity.BETA

        class FakeBetaChild(FakeBetaComponent):
            pass

        assert FakeBetaChild.definition().maturity is il.Maturity.BETA

    def test_group_defaults_to_the_components_own_key(self):
        assert FakeComponent.group is None
        assert FakeComponent.definition().group == FakeComponent.key

    def test_group_declared_in_the_class_body_is_defined(self):
        class FakeGroupedComponent(Component):
            group = "fake_component"

        assert FakeGroupedComponent.definition().group == "fake_component"

    def test_an_unknown_maturity_fails_where_it_is_written(self):
        with pytest.raises(TypeError, match=r"FakeTypoComponent\.maturity: Input should be"):

            class FakeTypoComponent(Component):
                maturity = "gamma"  # ty: ignore[invalid-assignment]

    def test_definition_description_from_docstring(self):
        class FakeDocumentedComponent(Component):
            """A documented component."""

        assert FakeDocumentedComponent.definition().description == "A documented component."

    def test_definition_config_schema_strips_internal_fields(self):
        class FakeSerializable(Component):
            """Component with one user field and one class-declared internal field."""

            internal_fields = frozenset({"plumbing"})

            value: str = ""
            plumbing: str = ""

        schema = FakeSerializable.definition().config_schema
        assert set(schema["properties"]) == {"value"}

    def test_config_schema_lists_the_most_specific_fields_first(self):
        class FakeBase(Component):
            alpha: str | None = None
            beta: str | None = None

        class FakeMiddle(FakeBase):
            gamma: str | None = None

        class FakeLeaf(FakeMiddle):
            delta: str | None = None
            alpha: str | None = None

        assert list(FakeLeaf.config_schema()["properties"]) == ["delta", "alpha", "gamma", "beta"]

    def test_config_schema_is_built_once_per_class(self, monkeypatch):
        class FakeCached(Component):
            gamma: str | None = None

        builds = []
        generate = FakeCached.model_json_schema
        monkeypatch.setattr(FakeCached, "model_json_schema", lambda: builds.append(True) or generate())

        FakeCached.config_schema()
        FakeCached.config_schema()

        assert len(builds) == 1

    def test_config_schema_hands_out_a_copy(self):
        class FakeCopied(Component):
            gamma: str | None = None

        FakeCopied.config_schema()["properties"].pop("gamma")

        assert "gamma" in FakeCopied.config_schema()["properties"]

    def test_relations_exported(self):
        relations = Widget.definition().relations
        assert relations["connection"].model_dump(mode="json") == {
            "kind": "connection",
            "key": "conn",
            "many": False,
            "optional": False,
            "on_delete": "block",
            "name": "connection",
        }
        assert relations["destinations"].many is True


# -- Relation declaration and binding ------------------------------------------


class Conn(il.Connection):
    """Connection for binding tests; the required secret is read from the environment, not from a binding."""

    api_secret: str = il.SecretField()


class Cfg(il.Config):
    """Config for binding tests; every field is defaulted, so the relation fills itself."""

    threshold: int = il.InputField(default=1)


class Dest(il.MemoryDestination):
    """Destination declaring its connection by annotation."""

    connection: Conn


class NeedyDest(il.MemoryDestination):
    """Destination with a required field, so a relation targeting it can never fill itself."""

    bucket: str


class Widget(il.Source):
    """Source with a connection it may be built without, an explicit optional config, and a config that fills itself."""

    connection: Conn = il.Relation()
    config: Cfg | None = il.Relation(Cfg, optional=True)
    fallback: Cfg = il.Relation(Cfg)


class Gadget(il.Source):
    """Source whose one non-optional relation nothing can fill: no default, no settings target."""

    store: NeedyDest = il.Relation(NeedyDest)


class Peer(il.Source):
    """Source whose ``peers`` relation declares no key, so it would accept itself."""

    peers: list[il.Source] = il.Relation("source", many=True, optional=True)


class TestValidateClassvars:
    """A class's own settings are checked against their declared ClassVar types."""

    def test_valid_settings_are_stored_as_their_declared_type(self):
        class FakeSettings(Component):
            icon = "carbon:data"
            maturity = il.Maturity.BETA

        @il.connection(maturity="alpha")
        class FakeDecorated(il.Connection):
            """A connection whose maturity the decorator sets as a string."""

        assert FakeSettings.maturity is il.Maturity.BETA
        assert FakeDecorated.maturity is il.Maturity.ALPHA

    def test_a_wrong_type_raises_naming_the_class_and_setting(self):
        with pytest.raises(TypeError, match=r"FakeWrongIcon\.icon: Input should be a valid string"):

            class FakeWrongIcon(Component):
                icon = 1  # ty: ignore[invalid-assignment]

    def test_a_field_named_after_a_setting_is_refused(self):
        with pytest.raises(TypeError, match=r"FakeShadowing\.icon is a field named after the 'icon' setting"):

            class FakeShadowing(Component):
                icon: int = 1  # ty: ignore[incompatible-attribute-override]

    def test_a_field_named_key_is_refused_rather_than_erasing_the_class_key(self):
        with pytest.raises(TypeError, match=r"FakeKeyed\.key is a field named after the 'key' setting"):

            class FakeKeyed(il.Connection):
                key: str  # ty: ignore[incompatible-attribute-override]

    def test_inherited_values_are_not_revalidated(self):
        class FakeParent(Component):
            maturity = il.Maturity.ALPHA

        class FakeChild(FakeParent):
            pass

        assert FakeChild.maturity is il.Maturity.ALPHA
        assert "maturity" not in FakeChild.__dict__

    def test_settings_lists_every_public_classvar_with_its_type(self):
        settings = Component._classvars()
        assert settings["icon"] is str
        assert settings["maturity"] is il.Maturity
        assert "kind" not in settings and "relations" not in settings

    def test_relations_are_sorted_into_the_namespace(self):
        relation = il.Relation("asset", "orders", optional=True)

        entries, _ = il.Asset._sort_settings({"relations": {"upstream": relation}})

        assert entries == {"relations": {"upstream": relation}}

    def test_the_identity_field_is_never_a_setting(self):
        with pytest.raises(TypeError, match=r"does not accept 'id'"):
            il.Asset._sort_settings({"id": "fixed"})

    def test_a_relation_name_points_at_the_relation_channel(self):
        with pytest.raises(TypeError, match=r'relations=\{"destinations": \.\.\.\}'):
            il.Asset._sort_settings({"destinations": [il.MemoryDestination]})


class TestCollect:
    def test_annotation_becomes_relation(self):
        assert Dest.relations["connection"].kind == "connection"
        assert Dest.relations["connection"].key == "conn"
        assert "connection" not in Dest.model_fields

    def test_an_empty_relation_takes_its_target_from_the_annotation(self):
        relation = Widget.relations["connection"]
        assert (relation.kind, relation.key, relation.target, relation.optional) == ("connection", "conn", Conn, False)
        assert "connection" not in Widget.model_fields

    def test_an_empty_relation_keeps_the_flags_it_is_given(self):
        class FakeFlagged(il.Source):
            config: Cfg | None = il.Relation(on_delete="detach")
            connection: Conn = il.Relation(optional=True)

        config, connection = FakeFlagged.relations["config"], FakeFlagged.relations["connection"]
        assert (config.target, config.optional, config.on_delete) == (Cfg, True, "detach")
        assert (connection.target, connection.optional) == (Conn, True)

    def test_an_empty_relation_without_a_component_annotation_is_a_definition_error(self):
        with pytest.raises(TypeError, match=r"FakeUntargeted\.limit = Relation\(\) names no target"):

            class FakeUntargeted(il.Source):
                limit: int = il.Relation()

    def test_relation_attribute_keeps_flags(self):
        assert Widget.relations["config"].optional is True
        assert Widget.relations["config"].name == "config"

    def test_anchor_relations_inherited(self):
        assert Widget.relations["destinations"].many is True

    def test_subclass_replaces_same_name(self):
        class Narrow(Widget):
            connection: Conn | None = il.Relation(Conn, optional=True)  # ty: ignore[incompatible-attribute-override]

        assert Narrow.relations["connection"].optional is True
        assert Widget.relations["connection"].optional is False

    def test_non_component_annotation_stays_a_field(self):
        assert "dataset" in Widget.model_fields
        assert "dataset" not in Widget.relations

    def test_a_component_annotation_left_as_a_field_is_a_definition_error(self):
        # Collected against the declaring module, resolved by pydantic against
        # the defining scope: a class local to this test is seen by one only.
        class LocalConn(il.Connection):
            """A connection the collector's module namespace cannot see."""

        with pytest.raises(TypeError, match="not collected as a relation"):

            class Local(il.Source):
                connection: LocalConn

    def test_a_relation_named_after_a_setting_is_a_definition_error(self):
        with pytest.raises(TypeError, match="relation named after the 'storage' setting"):

            @il.asset(relations={"storage": il.Relation("asset", "files")})
            def stored() -> list:  # pragma: no cover
                return []

    def test_annotation_naming_a_later_class_is_a_definition_error(self):
        with pytest.raises(TypeError, match="could not be resolved"):

            class Early(il.Source):
                connection: LaterConn  # noqa: F821  # ty: ignore[unresolved-reference]


class TestBind:
    def test_kwargs_bind(self):
        connection = Conn(api_secret="s")
        widget = Widget(connection=connection)
        assert widget.connection is connection
        assert widget.bound("connection") is connection

    def test_unbound_single_without_a_fallback_is_none_and_many_is_empty(self):
        assert Gadget().store is None
        assert Widget(connection=Conn(api_secret="s")).destinations == []

    def test_a_fallback_is_not_bound_but_the_attribute_reads_it(self):
        widget = Widget(connection=Conn(api_secret="s"))
        assert widget.bound("fallback") is None
        assert isinstance(widget.fallback, Cfg)

    def test_a_fallback_is_built_by_each_read_and_never_bound(self):
        widget = Widget(connection=Conn(api_secret="s"))
        assert widget.fallback is not widget.fallback
        assert widget.bound("fallback") is None

    def test_missing_required_is_a_build_error(self):
        gadget = Gadget()
        with pytest.raises(ConfigError, match="store"):
            gadget.validate_relations()

    def test_a_settings_relation_is_left_to_the_read(self, monkeypatch):
        # A connection's required fields come from the environment, so an
        # unbound one builds and only the read can fail.
        monkeypatch.delenv("api_secret", raising=False)
        monkeypatch.delenv("API_SECRET", raising=False)
        widget = Widget()

        assert widget.bound("connection") is None
        with pytest.raises(ValidationError):
            widget.resolve("connection")
        with pytest.raises(ValidationError):
            _ = widget.connection

    def test_wrong_kind_rejected(self):
        with pytest.raises(ConfigError, match="connection"):
            Widget(connection=Cfg())  # ty: ignore[invalid-argument-type]

    def test_a_relation_refuses_the_component_itself(self):
        peer = Peer()
        other = Peer()

        with pytest.raises(ConfigError, match=rf"cannot point at the component itself \(id '{peer.id}'\)"):
            peer.bind("peers", peer)
        peer.bind("peers", other)
        assert peer.peers == [other]

    def test_single_relation_rejects_two_targets_at_once(self):
        widget = Widget(connection=Conn(api_secret="s"))
        with pytest.raises(ConfigError, match="single"):
            widget.bind("connection", Conn(api_secret="a"), Conn(api_secret="b"))

    def test_a_second_bind_replaces_a_single_relation(self):
        original = Conn(api_secret="s")
        widget = Widget(connection=original)
        replacement = Conn(api_secret="other")
        widget.bind("connection", replacement)
        assert widget.connection is replacement

    def test_many_accumulates(self):
        widget = Widget(connection=Conn(api_secret="s"))
        first, second = Dest(connection=Conn(api_secret="a")), Dest(connection=Conn(api_secret="b"))
        widget.bind("destinations", first)
        widget.bind("destinations", second)
        assert widget.destinations == [first, second]

    def test_many_ignores_a_target_it_already_holds(self):
        widget = Widget(connection=Conn(api_secret="s"))
        destination = Dest(connection=Conn(api_secret="a"))
        widget.bind("destinations", destination, destination)
        assert widget.destinations == [destination]

    def test_unbind_detaches_optional(self):
        config = Cfg()
        widget = Widget(connection=Conn(api_secret="s"), config=config)
        widget.unbind("config", config)
        assert widget.bound("config") is None

    def test_unbind_refuses_to_empty_required(self):
        connection = Conn(api_secret="s")
        widget = Widget(connection=connection)
        with pytest.raises(ConfigError, match="non-optional"):
            widget.unbind("connection", connection)

    def test_unknown_relation_name_raises(self):
        widget = Widget(connection=Conn(api_secret="s"))
        with pytest.raises(KeyError, match="declares no relation 'nope'"):
            widget.bound("nope")

    def test_unknown_kwarg_is_a_type_error(self):
        with pytest.raises(TypeError, match="unexpected"):
            Widget(connection=Conn(api_secret="s"), nope=1)  # ty: ignore[unknown-argument]


class TestSetAttrRelations:
    """Attribute assignment on a relation name rebinds it.

    The replacement is validated before the existing binding is cleared, so a
    rejected reassignment leaves the previous binding intact.
    """

    def test_assigning_a_list_binds_every_element(self):
        widget = Widget(connection=Conn(api_secret="s"))
        dest = Dest(connection=Conn(api_secret="a"))
        widget.destinations = [dest]
        assert widget.destinations == [dest]

    def test_assigning_none_clears_an_optional_relation(self):
        widget = Widget(connection=Conn(api_secret="s"), config=Cfg())
        widget.config = None
        assert widget.bound("config") is None

    def test_assigning_none_to_a_non_optional_relation_raises(self):
        connection = Conn(api_secret="s")
        widget = Widget(connection=connection)
        with pytest.raises(ConfigError, match="non-optional"):
            widget.connection = None  # ty: ignore[invalid-assignment]
        assert widget.connection is connection

    def test_assigning_a_single_component_to_a_many_relation_raises(self):
        widget = Widget(connection=Conn(api_secret="s"))
        with pytest.raises(TypeError, match="many-valued"):
            widget.destinations = Dest(connection=Conn(api_secret="a"))  # ty: ignore[invalid-assignment]
        assert widget.destinations == []

    def test_assigning_duplicates_collapses_them(self):
        widget = Widget(connection=Conn(api_secret="s"))
        dest = Dest(connection=Conn(api_secret="a"))
        widget.destinations = [dest, dest]
        assert widget.destinations == [dest]

    def test_assigning_wrong_kind_raises(self):
        widget = Widget(connection=Conn(api_secret="s"))
        with pytest.raises(ConfigError, match="connection"):
            widget.connection = Cfg()  # ty: ignore[invalid-assignment]

    def test_failed_reassignment_leaves_original_binding_intact(self):
        connection = Conn(api_secret="s")
        widget = Widget(connection=connection)
        with pytest.raises(ConfigError, match="connection"):
            widget.connection = Cfg()  # ty: ignore[invalid-assignment]
        assert widget.connection is connection


# -- Ownership and validation --------------------------------------------------


class TestOwned:
    def test_a_component_owns_nothing_even_when_a_held_one_points_at_it(self) -> None:
        child = FakeOtherComponent(value="c")
        holder = FakeComponent(child=child)
        child.parent = holder

        assert holder.owned == []
        assert (holder.to_spec().init or {})["child"]["path"] == FakeOtherComponent.classpath()


class TestValidateRelations:
    def test_identity_mismatch_reported(self) -> None:
        widget = Widget(connection=Conn(api_secret="s"))
        widget._bound["connection"] = [Cfg()]  # bypass bind to simulate a stale binding
        with pytest.raises(ConfigError, match="connection"):
            widget.validate_relations()

    def test_asset_target_must_be_a_node_when_nodes_given(self) -> None:
        class Up(il.Asset):
            def data(self, context: il.ExecutionContext) -> list[dict]:
                return []

        class Down(il.Asset):
            up: il.Asset = il.Relation("asset", "up")

            def data(self, context: il.ExecutionContext, up: il.Upstream) -> list[dict]:
                return []

        upstream = Up()
        down = Down(up=upstream)
        down.validate_relations({upstream.id: upstream})
        with pytest.raises(ConfigError, match="not in the DAG"):
            down.validate_relations({})

    def test_construction_binds_but_does_not_validate(self) -> None:
        # Wiring is piecewise, so completeness is checked where the graph is whole, not in __init__.
        class Needy(il.Asset):
            connection: il.Connection = il.Relation("connection", "conn")

            def data(self, context: il.ExecutionContext, connection: il.Connection) -> list[dict]:
                return []

        needy = Needy()
        with pytest.raises(ConfigError, match="'connection' is unbound and non-optional"):
            needy.validate_relations()
        with pytest.raises(ConfigError, match="'connection' is unbound and non-optional"):
            il.DAG(needy)

    def test_parentless_owner_leaves_sibling_upstreams_to_the_graph(self) -> None:
        # A standalone asset has no source to fill a bare-key upstream; the DAG wires it.
        class Down(il.Asset):
            def data(self, context: il.ExecutionContext, up: il.Upstream) -> list[dict]:
                return []

        down = Down()
        assert down.bound("up") is None
        with pytest.raises(ConfigError, match="'up' is unbound and non-optional"):
            down.validate_relations({})


# -- Serialization: to_spec, from_spec, reconstruct, round-trip, discriminator ----


class TestSerialization:
    # -- to_spec: shape and content ----------------------------------------

    def test_to_spec_returns_component_spec(self):
        spec = FakeResource(text="abc").to_spec()
        assert isinstance(spec, Spec)

    def test_to_spec_captures_path_and_id(self):
        resource = FakeResource(id="fixed123", text="abc")
        spec = resource.to_spec()
        assert spec.path == resource.path()
        assert spec.id == "fixed123"

    def test_to_spec_omits_id_from_init(self):
        resource = FakeResource(id="fixed123", text="abc")
        init = resource.to_spec().init or {}
        assert "id" not in init

    def test_to_spec_omits_none_valued_fields(self):
        component = FakeComponent(child=None)
        init = component.to_spec().init or {}
        assert "child" not in init

    def test_to_spec_captures_scalar_fields(self):
        resource = FakeResource(text="abc", value="xyz")
        init = resource.to_spec().init or {}
        assert init.get("text") == "abc"
        assert init.get("value") == "xyz"

    def test_to_spec_serializes_enum_as_value(self):
        component = FakeComponent(text="abc", mode=Mode.SLOW)
        init = component.to_spec().init or {}
        assert init["mode"] == "slow"

    def test_to_spec_serializes_date_as_iso_string(self):
        component = FakeComponent(text="abc", date=dt.date(2026, 4, 9))
        init = component.to_spec().init or {}
        assert init["date"] == "2026-04-09"

    # -- Round-trip: every nesting shape ------------------------------------

    def test_roundtrip_plain_component(self):
        resource = FakeResource(text="abc", value="xyz")
        restored = Component.from_spec(resource.to_spec())
        assert isinstance(restored, FakeResource)
        assert restored.text == "abc"
        assert restored.value == "xyz"

    def test_roundtrip_preserves_instance_id(self):
        resource = FakeResource(id="fixedid1", text="abc")
        restored = Component.from_spec(resource.to_spec())
        assert restored.id == "fixedid1"

    def test_roundtrip_generates_new_id_when_absent(self):
        spec = Spec(path=FakeResource().path(), id="", init={"text": "abc"})
        restored = Component.from_spec(spec)
        assert restored.id  # generated by model_post_init
        import uuid as _uuid

        assert str(_uuid.UUID(restored.id)) == restored.id

    def test_roundtrip_single_nested_component(self):
        component = FakeComponent(child=FakeOtherComponent(value="v1"))
        restored = FakeComponent.from_spec(component.to_spec())
        assert isinstance(restored.child, FakeOtherComponent)
        assert restored.child.value == "v1"

    def test_roundtrip_list_of_components(self):
        component = FakeComponent(
            children=[
                FakeOtherComponent(value="v1"),
                FakeResource(text="r1"),
            ]
        )
        restored = FakeComponent.from_spec(component.to_spec())
        assert isinstance(restored.children, list)
        assert len(restored.children) == 2
        assert isinstance(restored.children[0], FakeOtherComponent)
        assert isinstance(restored.children[1], FakeResource)
        assert restored.children[0].value == "v1"
        assert restored.children[1].text == "r1"

    def test_roundtrip_dict_of_components(self):
        component = FakeComponent(
            resources={
                "primary": FakeResource(text="a"),
                "secondary": FakeResource(text="b"),
            }
        )
        restored = FakeComponent.from_spec(component.to_spec())
        assert set(restored.resources) == {"primary", "secondary"}
        assert isinstance(restored.resources["primary"], FakeResource)
        assert restored.resources["primary"].text == "a"
        assert restored.resources["secondary"].text == "b"

    def test_roundtrip_mixed_nested_shapes(self):
        component = FakeComponent(
            child=FakeOtherComponent(value="v0"),
            children=[FakeOtherComponent(value="v1"), FakeResource(text="r1")],
            resources={"r": FakeResource(text="abc", value="xyz")},
            labels=["a", "b"],
        )
        restored = FakeComponent.from_spec(component.to_spec())

        assert isinstance(restored.child, FakeOtherComponent)
        assert restored.child.value == "v0"

        assert isinstance(restored.children, list)
        assert [type(ch).__name__ for ch in restored.children] == [
            "FakeOtherComponent",
            "FakeResource",
        ]

        assert isinstance(restored.resources["r"], FakeResource)
        assert restored.resources["r"].text == "abc"
        assert restored.labels == ["a", "b"]

    def test_roundtrip_via_json_string(self):
        """Spec must survive a full JSON string round-trip."""
        component = FakeComponent(
            mode=Mode.SLOW,
            child=FakeOtherComponent(value="v1"),
            resources={"r": FakeResource(text="abc")},
        )
        spec_json = component.to_spec().model_dump_json()
        reloaded_spec = Spec.model_validate_json(spec_json)
        restored = reloaded_spec.reconstruct()

        assert isinstance(restored, FakeComponent)
        assert restored.mode == Mode.SLOW
        assert isinstance(restored.child, FakeOtherComponent)
        assert restored.child.value == "v1"
        r = restored.resources["r"]
        assert isinstance(r, FakeResource)
        assert r.text == "abc"

    # -- from_spec entry point ---------------------------------------------

    def test_from_spec_accepts_component_spec(self):
        spec = FakeResource(text="abc").to_spec()
        restored = Component.from_spec(spec)
        assert isinstance(restored, FakeResource)

    def test_from_spec_accepts_plain_dict(self):
        spec_dict = FakeResource(text="abc").to_spec().model_dump(mode="json")
        restored = Component.from_spec(spec_dict)
        assert isinstance(restored, FakeResource)
        assert restored.text == "abc"

    def test_from_spec_on_subclass_reconstructs_via_path(self):
        spec = FakeResource(text="abc").to_spec()
        restored = FakeResource.from_spec(spec)
        assert isinstance(restored, FakeResource)
        assert restored.text == "abc"

    def test_from_spec_on_subclass_walks_nested_specs(self):
        component = FakeComponent(
            children=[FakeOtherComponent(value="v1"), FakeResource(text="r1")],
        )
        restored = FakeComponent.from_spec(component.to_spec())
        assert isinstance(restored.children, list)
        assert isinstance(restored.children[0], FakeOtherComponent)
        assert isinstance(restored.children[1], FakeResource)

    # -- Spec discriminator edge cases -------------------------------------

    def test_user_dict_with_path_key_not_mistaken_for_spec(self):
        """A user dict containing 'path' but with extra keys stays a plain dict."""
        r = FakeResource(data={"path": "foo", "extra": "bar"})
        restored = Component.from_spec(r.to_spec())
        assert isinstance(restored, FakeResource)
        assert restored.data == {"path": "foo", "extra": "bar"}

    def test_component_shaped_dict_inside_user_dict_is_reconstructed(self):
        """A Spec-shaped dict nested inside a user dict is walked and reconstructed."""
        component = FakeComponent(resources={"r": FakeResource(text="abc")})
        restored = Component.from_spec(component.to_spec())
        assert isinstance(restored, FakeComponent)
        assert isinstance(restored.resources["r"], FakeResource)

    # -- Error cases -------------------------------------------------------

    def test_reconstruct_raises_on_bad_path(self):
        spec = Spec(path="does.not.exist.Thing", id="", init=None)
        with pytest.raises((ImportError, AttributeError)):
            spec.reconstruct()


class TestSpecRule:
    """Relations in the wire format: inline once, then by reference."""

    def test_a_relation_with_nothing_bound_is_omitted(self) -> None:
        widget = Widget(connection=Conn(api_secret="s"))
        init = widget.to_spec().init or {}
        assert "config" not in init
        assert "fallback" not in init
        assert "destinations" not in init

    def test_a_single_valued_relation_emits_one_value_and_a_many_one_a_list(self) -> None:
        destination = Dest(connection=Conn(api_secret="s"))
        widget = Widget(connection=Conn(api_secret="s"), destinations=[destination])
        init = widget.to_spec().init or {}
        assert init["connection"]["path"] == Conn.classpath()
        assert init["destinations"] == [destination.to_spec().model_dump(mode="json", exclude_defaults=True)]

    def test_a_parentless_target_is_inline_once_then_referenced(self) -> None:
        destination = Dest(connection=Conn(api_secret="s"))
        first = Widget(connection=Conn(api_secret="s"), destinations=[destination])
        second = Widget(connection=Conn(api_secret="s"), destinations=[destination])
        job = il.CronJob(cron="0 6 * * *", targets=[first, second])

        init = job.to_spec().init or {}
        assert init["targets"][0]["init"]["destinations"][0]["path"] == Dest.classpath()
        assert init["targets"][1]["init"]["destinations"][0] == {"ref": destination.id}

    def test_every_emitted_component_carries_its_id(self) -> None:
        widget = Widget(connection=Conn(api_secret="s"))
        spec = widget.to_spec()
        assert spec.id == widget.id
        assert (spec.init or {})["connection"]["id"] == widget.connection.id

    def test_round_trip_shares_a_referenced_instance(self) -> None:
        destination = Dest(connection=Conn(api_secret="s"))
        first = Widget(connection=Conn(api_secret="s"), destinations=[destination])
        second = Widget(connection=Conn(api_secret="s"), destinations=[destination])
        job = il.CronJob(cron="0 6 * * *", targets=[first, second])

        rebuilt = il.CronJob.from_spec(job.to_spec())
        rebuilt_first, rebuilt_second = rebuilt.targets
        assert rebuilt_first.destinations[0] is rebuilt_second.destinations[0]
        assert rebuilt_first.destinations[0].id == destination.id


class TestCatalogKeySpecs:
    """Specs reference components by import ``path`` or catalog ``key``."""

    def test_key_resolves_through_catalog(self):
        from interloper.catalog import Catalog

        catalog = Catalog(components={"fake_resource": FakeResource.definition()})
        spec = Spec(key="fake_resource", init={"text": "abc"})
        instance = spec.reconstruct(catalog)
        assert isinstance(instance, FakeResource)
        assert instance.text == "abc"

    def test_unknown_catalog_key_raises(self):
        from interloper.catalog import Catalog
        from interloper.errors import CatalogKeyError

        with pytest.raises(CatalogKeyError, match="Unknown catalog key 'nope'"):
            Spec(key="nope").reconstruct(Catalog(components={}))

    def test_from_spec_passes_the_catalog(self):
        from interloper.catalog import Catalog

        catalog = Catalog(components={"fake_resource": FakeResource.definition()})
        instance = FakeResource.from_spec(Spec(key="fake_resource"), catalog)
        assert isinstance(instance, FakeResource)


class TestKeyResolution:
    """``resolve_key`` raises rather than returning None; a stale key fails loudly."""

    def test_resolves_the_class(self):
        from interloper.catalog import Catalog

        catalog = Catalog(components={"fake_resource": FakeResource.definition()})
        assert Component.resolve_key("fake_resource", catalog) is FakeResource

    def test_absent_key_raises(self):
        from interloper.catalog import Catalog
        from interloper.errors import CatalogKeyError

        with pytest.raises(CatalogKeyError, match="Unknown catalog key 'gone'"):
            Component.resolve_key("gone", Catalog(components={}))

    def test_subclass_receiver_rejects_another_kind(self):
        from interloper.catalog import Catalog

        catalog = Catalog(components={"fake_resource": FakeResource.definition()})
        with pytest.raises(TypeError, match="does not resolve to a Source class"):
            il.Source.resolve_key("fake_resource", catalog)

    def test_unimportable_path_raises(self):
        from interloper.catalog import Catalog

        # A key that outlived its class: the catalog entry survives in a
        # persisted row, the module it names no longer has the attribute.
        definition = FakeResource.definition().model_copy(update={"path": "interloper.resource.base.Gone"})
        catalog = Catalog(components={"fake_resource": definition})
        with pytest.raises(AttributeError):
            Component.resolve_key("fake_resource", catalog)


class TestStrictInitKwargs:
    """Unknown init kwargs fail loudly instead of being silently dropped."""

    def test_unknown_kwarg_raises(self):
        with pytest.raises(TypeError, match=r"unexpected keyword argument.*nope"):
            FakeComponent(nope=1)  # ty: ignore[unknown-argument]


class TestPublicApi:
    """The relation model's names are the ones the package exports."""

    def test_public_relation_names(self) -> None:
        from interloper.asset.upstream import Upstream
        from interloper.component import ComponentIdentity, Relation

        assert il.Relation is Relation
        assert il.ComponentIdentity is ComponentIdentity
        assert il.Upstream is Upstream

    def test_retired_names_are_gone(self) -> None:
        for retired in ("Dependency", "RelationDefinition", "ResourceRef", "AssetIdentity"):
            assert not hasattr(il, retired)


class TestEventMetadata:
    """One builder for every event's metadata."""

    def test_carries_identity_run_metadata_and_window(self):
        import datetime as dt

        from interloper.partitioning import TimePartition

        component = FakeComponent(id="c1")
        built = component.event_metadata({"run_id": "r1"}, TimePartition(dt.date(2026, 1, 1)).window, attempt=2)
        assert built == {
            "run_id": "r1",
            "component_id": "c1",
            "component_kind": FakeComponent.kind,
            "component_key": FakeComponent.key,
            "qualified_key": FakeComponent.key,
            "window": "2026-01-01",
            "attempt": 2,
        }

    def test_window_is_none_when_unscoped_and_parent_id_only_with_a_parent(self):
        component = FakeComponent(id="c1")
        assert component.event_metadata({})["window"] is None
        assert "parent_id" not in component.event_metadata({})
        parent = FakeComponent(id="p1")
        component.parent = parent
        assert component.event_metadata({})["parent_id"] == "p1"
        assert component.event_metadata({})["qualified_key"] == f"{FakeComponent.key}.{FakeComponent.key}"


class TestFromInit:
    def test_a_component_holds_its_references_and_is_registered(self) -> None:
        context = SerializationContext()

        widget = Widget.from_init({"connection": {"ref": "c1"}}, context)

        assert context.components[widget.id] is widget
        assert widget.bound("connection") is None

    def test_a_field_the_class_does_not_declare_is_refused_naming_it_never_its_value(self) -> None:
        spec = Spec(path=FakeComponent.classpath(), init={"text": "kept", "retired": "s3cret-value"})

        with pytest.raises(ConfigError, match="FakeComponent declares no field or relation 'retired'") as raised:
            spec.reconstruct()

        assert "s3cret-value" not in str(raised.value)

    def test_a_relation_the_class_does_not_declare_is_refused_naming_it(self) -> None:
        context = SerializationContext()

        with pytest.raises(ConfigError, match="Widget declares no field or relation 'mystery'"):
            Widget.from_init({"connection": {"ref": "c1"}, "mystery": {"ref": "c2"}}, context)
        assert context.components == {}

    def test_construction_outside_a_spec_keeps_its_type_error(self) -> None:
        with pytest.raises(TypeError, match=r"unexpected keyword argument.*retired"):
            FakeComponent(retired="x")  # ty: ignore[unknown-argument]


# -- Parent and bound ids ------------------------------------------------------


class OwningSource(il.Source):
    """Source owning one asset, for ownership tests."""

    class Item(il.Asset):
        """One row."""

        sibling: il.Asset | None = il.Relation("asset", "*.item", optional=True)

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


class TestParentAndBoundIds:
    def test_parent_id_is_the_owners_id(self) -> None:
        source = OwningSource()
        assert source.assets[0].parent_id == source.id
        assert source.parent_id is None

    def test_bound_ids_lists_the_own_binding(self) -> None:
        source, target = OwningSource(), OwningSource()
        assert source.bound_ids(il.UPSTREAM) == []
        source.bind(il.UPSTREAM, target)
        assert source.bound_ids(il.UPSTREAM) == [target.id]
        assert source.bound_ids("undeclared") == []


# -- Lazy bindings -------------------------------------------------------------


class LazyShop(il.Source):
    """Source whose asset reads the source's connection through it."""

    connection: Conn = il.Relation()

    class Orders(il.Asset):
        """One order row, read with the source's connection."""

        connection: Conn = il.Relation(Conn)

        def data(self, connection: Conn) -> Any:  # pragma: no cover
            return []


class LazyReport(il.Asset):
    """Standalone asset reading the shop's orders and naming any number of sources."""

    orders: il.Asset = il.Relation("asset", "lazy_shop.orders")
    sources: list[il.Source] = il.Relation("source", many=True, optional=True)

    def data(self, orders: il.Upstream) -> Any:  # pragma: no cover
        return []


def _ref(lazy: LazyCollection, component: il.Component) -> il.ComponentRef:
    ref = lazy.get(component.id)
    assert isinstance(ref, il.ComponentRef)
    return ref


class TestLazyBindings:
    """A relation holds refs until it is read: a read builds them, one load per collection; a check builds nothing."""

    @pytest.fixture
    def connection(self) -> Conn:
        return Conn(api_secret="s")

    @pytest.fixture
    def shop(self) -> LazyShop:
        return LazyShop()

    @pytest.fixture
    def other(self) -> LazyShop:
        return LazyShop()

    @pytest.fixture
    def lazy(self, shop: LazyShop, connection: Conn, other: LazyShop) -> LazyCollection:
        return LazyCollection(shop, connection, other)

    def test_binding_a_ref_builds_nothing(self, lazy: LazyCollection, shop: LazyShop) -> None:
        orders = shop.assets[0]
        report = LazyReport()

        report.bind("orders", _ref(lazy, orders))

        assert lazy.loads == []
        assert report.bound_ids("orders") == [orders.id]

    def test_reading_a_relation_builds_its_refs_in_one_load(self) -> None:
        shop_one, shop_two, shop_three = LazyShop(), LazyShop(), LazyShop()
        lazy = LazyCollection(shop_one, shop_two, shop_three)
        report = LazyReport()
        report.bind("sources", _ref(lazy, shop_one), _ref(lazy, shop_two), _ref(lazy, shop_three))

        bound = report.bound("sources")

        assert isinstance(bound, list)
        assert len(bound) == 3
        assert all(built is held for built, held in zip(bound, (shop_one, shop_two, shop_three), strict=True))
        assert lazy.loads == [(shop_one.id, shop_two.id, shop_three.id)]
        report.bound("sources")
        assert lazy.loads == [(shop_one.id, shop_two.id, shop_three.id)]

    def test_attribute_access_and_resolve_build_like_bound(self, lazy: LazyCollection, shop: LazyShop) -> None:
        orders = shop.assets[0]
        report = LazyReport()
        report.bind("orders", _ref(lazy, orders))

        assert report.orders is orders
        assert lazy.loads == [(orders.id,)]
        assert report.resolve("orders") is orders
        assert lazy.loads == [(orders.id,)]

    def test_checks_build_nothing(
        self, lazy: LazyCollection, shop: LazyShop, connection: Conn, other: LazyShop
    ) -> None:
        orders = shop.assets[0]
        report = LazyReport()
        peer = Peer()
        peers = LazyCollection(peer)

        with pytest.raises(ConfigError, match="does not accept"):
            report.bind("orders", _ref(lazy, connection))
        with pytest.raises(ConfigError, match="cannot point at the component itself"):
            peer.bind("peers", _ref(peers, peer))
        report.bind("orders", _ref(lazy, orders))
        report.bind("sources", _ref(lazy, shop), _ref(lazy, other))
        shop.bind("connection", _ref(lazy, connection))

        report.validate_relations()
        report.validate_relations({orders.id: orders})
        with pytest.raises(ConfigError, match="not in the DAG"):
            report.validate_relations({})
        shop.validate_relations()
        orders.validate_relations()
        assert lazy.loads == []
        assert peers.loads == []

    def test_a_read_through_the_owner_builds_the_owners_refs(
        self, lazy: LazyCollection, shop: LazyShop, connection: Conn
    ) -> None:
        shop.bind("connection", _ref(lazy, connection))

        assert shop.assets[0].resolve("connection") is connection
        assert lazy.loads == [(connection.id,)]
        assert shop.bound("connection") is connection
        assert lazy.loads == [(connection.id,)]

    def test_a_load_returning_no_instance_for_a_requested_id_is_a_config_error(
        self, shop: LazyShop, other: LazyShop
    ) -> None:
        class ForgetfulCollection(LazyCollection):
            """A collection whose load leaves out the first id it is asked for."""

            def load(self, *component_ids: str) -> list[il.Component]:
                """Load every id but the first.

                Args:
                    *component_ids: The ids to load.

                Returns:
                    The held components of every id but the first.
                """
                return super().load(*component_ids)[1:]

        forgetful = ForgetfulCollection(shop, other)
        report = LazyReport()
        report.bind("sources", _ref(forgetful, shop), _ref(forgetful, other))

        with pytest.raises(ConfigError, match=f"loaded no component with id {shop.id}$"):
            report.bound("sources")

    def test_bound_builds_only_the_own_binding(self, lazy: LazyCollection, shop: LazyShop, connection: Conn) -> None:
        shop.bind("connection", _ref(lazy, connection))

        assert shop.assets[0].bound("connection") is None
        assert lazy.loads == []

    def test_bindings_dedupe_by_id(self, lazy: LazyCollection, shop: LazyShop) -> None:
        report = LazyReport()

        report.bind("sources", _ref(lazy, shop))
        report.bind("sources", shop)

        assert report.bound_ids("sources") == [shop.id]

    def test_a_built_component_bound_after_its_ref_takes_the_refs_place(
        self, lazy: LazyCollection, shop: LazyShop, other: LazyShop
    ) -> None:
        report = LazyReport()

        report.bind("sources", _ref(lazy, shop), _ref(lazy, other))
        report.bind("sources", shop)

        bound = report.bound("sources")
        assert isinstance(bound, list)
        assert bound[0] is shop
        assert bound[1] is other
        assert lazy.loads == [(other.id,)]

    def test_unbind_matches_by_id(self, lazy: LazyCollection, shop: LazyShop, other: LazyShop) -> None:
        report = LazyReport()
        report.bind("sources", _ref(lazy, shop), _ref(lazy, other))

        report.unbind("sources", shop)

        assert report.bound_ids("sources") == [other.id]
        assert lazy.loads == []

    def test_unbinding_a_ref_detaches_the_built_component_of_its_id(
        self, lazy: LazyCollection, shop: LazyShop, other: LazyShop
    ) -> None:
        report = LazyReport()
        report.bind("sources", shop, other)

        report.unbind("sources", _ref(lazy, shop))

        assert report.bound_ids("sources") == [other.id]
        assert lazy.loads == []

    def test_refs_from_two_collections_load_once_per_collection_in_binding_order(self) -> None:
        shop_one, shop_two, shop_three = LazyShop(), LazyShop(), LazyShop()
        first, second = LazyCollection(shop_one, shop_two), LazyCollection(shop_three)
        report = LazyReport()
        report.bind("sources", _ref(first, shop_one), _ref(second, shop_three), _ref(first, shop_two))

        bound = report.bound("sources")

        assert isinstance(bound, list)
        assert all(built is held for built, held in zip(bound, (shop_one, shop_three, shop_two), strict=True))
        assert first.loads == [(shop_one.id, shop_two.id)]
        assert second.loads == [(shop_three.id,)]
