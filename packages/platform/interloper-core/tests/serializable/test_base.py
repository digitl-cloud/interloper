"""Tests for ``interloper.serializable.base``."""

from __future__ import annotations

from typing import Any, ClassVar

import pytest

import interloper as il
from interloper.errors import SpecError
from interloper.normalizer import Normalizer
from interloper.serializable import Serializable, SerializationContext, Spec
from interloper.source import Source
from tests.conftest import LazyCollection

# -- Fixtures ------------------------------------------------------------------


class FakeSerializable(Serializable):
    """Minimal class-plus-configuration fixture."""

    text: str = ""


class FakeOtherSerializable(Serializable):
    """Second class, used to exercise type-mismatch scenarios."""

    value: str = ""


@il.destination(tags=["Cloud"])
class FakeRoundTripDestination(il.MemoryDestination):
    """A destination a decorator rebuilds."""


class FakeNamedSerializable(Serializable):
    """Declares fields named after settings a component carries."""

    alpha: str | None = None
    name: str | None
    key: str | None


class RefConn(il.Connection):
    """Connection filled by reference in reconstruction tests."""


class RefWidget(il.Source):
    """Source whose connection is filled by reference in reconstruction tests."""

    connection: RefConn


class OptionsWidget(il.Source):
    """Source with a plain mapping field, which no component is ever built from."""

    options: dict[str, Any] | None = None


class OwningSource(il.Source):
    """Source with one asset, for the ownership rules of the serialization context."""

    @il.asset
    def rows(self) -> list[dict[str, Any]]:
        return []


class ReadingSource(il.Source):
    """Source with a connection whose asset reads another source's rows, for what writing a spec builds."""

    connection: RefConn = il.Relation()

    class Report(il.Asset):
        """Reads the rows `OwningSource` owns."""

        rows: il.Asset | None = il.Relation("asset", "owning_source.rows", optional=True)

        def data(self, rows: il.Upstream) -> Any:  # pragma: no cover
            return []


# -- The Spec envelope ---------------------------------------------------------


class TestSpecEnvelope:
    """One total wire format: ``path`` XOR ``key``, optional ``id``, ``init``."""

    def test_roundtrip_preserves_class_and_config(self):
        spec = FakeSerializable(text="abc").to_spec()
        rebuilt = FakeSerializable.from_spec(spec)
        assert type(rebuilt) is FakeSerializable
        assert rebuilt.text == "abc"

    def test_serializable_spec_carries_no_id(self):
        assert FakeSerializable(text="abc").to_spec().id == ""

    def test_path_and_key_are_exclusive(self):
        with pytest.raises(ValueError, match="exactly one of 'path' or 'key'"):
            Spec(path="a.B", key="b")
        with pytest.raises(ValueError, match="exactly one of 'path' or 'key'"):
            Spec()

    def test_non_serializable_path_raises(self):
        with pytest.raises(TypeError, match="does not resolve to a Serializable class"):
            Spec(path="interloper.errors.SpecError").reconstruct()


class TestSpecFromYamlFile:
    """Spec documents load from YAML with env interpolation."""

    def test_loads_and_reconstructs(self, tmp_path):
        file = tmp_path / "spec.yaml"
        file.write_text(f"path: {FakeSerializable().path()}\ninit: {{text: abc}}\n")
        instance = Spec.from_file(file).reconstruct()
        assert isinstance(instance, FakeSerializable)
        assert instance.text == "abc"

    def test_env_placeholders_interpolate(self, tmp_path, monkeypatch):
        monkeypatch.setenv("FAKE_SPEC_TEXT", "from-env")
        file = tmp_path / "spec.yaml"
        file.write_text(f"path: {FakeSerializable().path()}\ninit:\n  text: ${{FAKE_SPEC_TEXT}}\n")
        instance = Spec.from_file(file).reconstruct()
        assert isinstance(instance, FakeSerializable)
        assert instance.text == "from-env"

    def test_missing_env_variable_raises(self, tmp_path):
        file = tmp_path / "spec.yaml"
        file.write_text(f"path: {FakeSerializable().path()}\ninit:\n  text: ${{FAKE_SPEC_MISSING}}\n")
        with pytest.raises(SpecError, match="undefined environment variable"):
            Spec.from_file(file)

    def test_invalid_yaml_raises(self, tmp_path):
        file = tmp_path / "spec.yaml"
        file.write_text("path: [unclosed")
        with pytest.raises(SpecError, match="Invalid YAML"):
            Spec.from_file(file)

    def test_missing_file_raises(self, tmp_path):
        with pytest.raises(SpecError, match="Cannot read spec file"):
            Spec.from_file(tmp_path / "nope.yaml")

    def test_non_mapping_raises(self, tmp_path):
        file = tmp_path / "spec.yaml"
        file.write_text("- a\n- list\n")
        with pytest.raises(SpecError, match="must be a YAML mapping"):
            Spec.from_file(file)


class TestSubclassScopedConstruction:
    """from_spec / from_spec_file honor the receiving class."""

    def test_from_spec_type_checks_the_receiver(self):
        spec = FakeSerializable(text="abc").to_spec()
        with pytest.raises(TypeError, match="does not reconstruct to a FakeOtherSerializable"):
            FakeOtherSerializable.from_spec(spec)

    def test_from_spec_file_reconstructs_for_the_receiver(self, tmp_path):
        file = tmp_path / "spec.yaml"
        file.write_text(f"path: {FakeSerializable().path()}\ninit: {{text: abc}}\n")
        instance = FakeSerializable.from_spec_file(file)
        assert isinstance(instance, FakeSerializable)
        assert instance.text == "abc"


class TestFieldNames:
    """``Serializable`` declares no settings, so a field may take any name."""

    def test_fields_named_like_component_settings_are_declared_as_written(self):
        required = {name for name, field in FakeNamedSerializable.model_fields.items() if field.is_required()}

        assert list(FakeNamedSerializable.model_fields) == ["alpha", "name", "key"]
        assert required == {"name", "key"}

    def test_they_roundtrip_through_a_spec(self):
        rebuilt = FakeNamedSerializable.from_spec(FakeNamedSerializable(name="x", key="k").to_spec())

        assert (rebuilt.name, rebuilt.key) == ("x", "k")


class TestStrictInit:
    """Unknown init kwargs fail loudly instead of being silently dropped."""

    def test_unknown_kwarg_raises(self):
        with pytest.raises(TypeError, match=r"unexpected keyword argument.*nope"):
            FakeSerializable(nope=1)  # ty: ignore[unknown-argument]


class TestReferences:
    """``{"ref": id}`` values are bound after construction, from the document or from its collection."""

    def test_a_reference_binds_the_instance_the_document_already_built(self):
        widget = RefWidget(connection=RefConn())
        rebuilt = RefWidget.from_spec(widget.to_spec())
        assert rebuilt.connection.id == widget.connection.id

    def test_an_unresolved_reference_without_a_collection_is_a_spec_error(self):
        spec = Spec(path=RefWidget.classpath(), init={"connection": {"ref": "nope"}})
        with pytest.raises(SpecError, match="unresolved reference 'nope'"):
            spec.reconstruct()

    def test_a_collection_supplies_a_missing_reference(self):
        connection = RefConn()
        spec = Spec(path=RefWidget.classpath(), init={"connection": {"ref": connection.id}})
        widget = RefWidget.from_spec(spec, collection=il.Collection(connection))
        assert widget.connection is connection

    def test_a_collection_reaches_from_spec_file(self, tmp_path):
        connection = RefConn()
        file = tmp_path / "widget.yaml"
        file.write_text(f"path: {RefWidget.classpath()}\ninit:\n  connection:\n    ref: {connection.id}\n")
        widget = RefWidget.from_spec_file(file, collection=il.Collection(connection))
        assert widget.connection is connection

    def test_a_reference_answered_by_a_ref_stays_unbuilt_until_read(self):
        connection = RefConn()
        lazy = LazyCollection(connection)
        spec = Spec(path=RefWidget.classpath(), init={"connection": {"ref": connection.id}})

        widget = RefWidget.from_spec(spec, collection=lazy)

        assert lazy.loads == []
        assert widget.connection is connection
        assert lazy.loads == [(connection.id,)]


class TestSerializationContext:
    """The reconstruction in progress: references held back, owners pinned, bound once whole."""

    def test_hold_takes_references_out_and_pins_the_owner(self):
        init = {"connection": {"ref": "c"}, "assets": {"revenue": {"dataset": "x", "orders": [{"ref": "o"}]}}}
        kept = SerializationContext().hold(init)

        assert "connection" not in kept
        assert kept["id"]
        revenue = kept["assets"]["revenue"]
        assert "orders" not in revenue
        assert revenue["dataset"] == "x"
        assert revenue["id"]

    def test_hold_keeps_a_declared_id_and_a_value_without_references(self):
        kept = SerializationContext().hold({"id": "root", "connection": {"ref": "c"}, "select": ["a"]})
        assert kept == {"id": "root", "select": ["a"]}

    def test_a_reference_mixed_with_an_inline_target_keeps_the_document_order(self):
        inline = il.MemoryDestination()
        referenced = il.MemoryDestination()
        spec = Spec(
            path=RefWidget.classpath(),
            init={
                "connection": RefConn().to_spec().model_dump(exclude_none=True),
                "destinations": [inline.to_spec().model_dump(exclude_none=True), {"ref": referenced.id}],
            },
        )
        widget = RefWidget.from_spec(spec, collection=il.Collection(referenced))
        assert [d.id for d in widget.destinations] == [inline.id, referenced.id]

    def test_a_parentless_target_is_written_once_then_referenced(self):
        destination = il.MemoryDestination()
        context = SerializationContext()

        first, second = context.emit(destination), context.emit(destination)

        assert first is not None and first["path"] == destination.path()
        assert second == Spec.reference(destination.id)

    def test_an_owned_target_is_referenced_when_carried_and_dropped_when_a_closed_context_is_not(self):
        asset = OwningSource().assets[0]

        assert SerializationContext().emit(asset) == Spec.reference(asset.id)
        assert SerializationContext([asset]).emit(asset) == Spec.reference(asset.id)
        assert SerializationContext([il.MemoryDestination()]).emit(asset) is None

    def test_a_closed_context_writes_its_own_copies_of_the_owned_components(self):
        original = OwningSource().assets[0]
        copy = original(enabled=False)

        assert SerializationContext().carried([original]) == [original]
        assert SerializationContext([copy]).carried([original]) == [copy]
        assert SerializationContext([il.MemoryDestination()]).carried([original]) == []

    def test_writing_a_spec_builds_only_what_it_writes_in_full(self):
        connection, other = RefConn(), OwningSource()
        rows = other.assets[0]
        lazy = LazyCollection(connection, other)
        connection_ref, rows_ref = lazy.get(connection.id), lazy.get(rows.id)
        assert isinstance(connection_ref, il.ComponentRef) and isinstance(rows_ref, il.ComponentRef)
        source = ReadingSource()
        source.bind("connection", connection_ref)
        source.assets[0].bind("rows", rows_ref)

        init = source.to_spec().init or {}

        assert lazy.loads == [(connection.id,)]
        assert init["connection"]["path"] == RefConn.classpath()
        assert init["connection"]["id"] == connection.id
        assert init["assets"]["report"]["rows"] == Spec.reference(rows.id)

    def test_inlines_answers_a_ref_from_its_ids(self):
        destination, other = il.MemoryDestination(), OwningSource()
        lazy = LazyCollection(destination, other)
        destination_ref, rows_ref = lazy.get(destination.id), lazy.get(other.assets[0].id)
        assert isinstance(destination_ref, il.ComponentRef) and isinstance(rows_ref, il.ComponentRef)
        context = SerializationContext()

        assert context.inlines(destination_ref)
        assert not context.inlines(rows_ref)
        context.add(destination)
        assert not context.inlines(destination_ref)
        assert lazy.loads == []

    def test_a_ref_two_roots_share_is_loaded_once_written_in_full_once_then_referenced(self):
        destination = il.MemoryDestination()
        lazy = LazyCollection(destination)
        destination_ref = lazy.get(destination.id)
        assert isinstance(destination_ref, il.ComponentRef)
        first, second = OwningSource(), OwningSource()
        first.bind("destinations", destination_ref)
        second.bind("destinations", destination_ref)
        context = SerializationContext()

        first_init = first.to_spec(context=context).init or {}
        second_init = second.to_spec(context=context).init or {}

        assert lazy.loads == [(destination.id,)]
        [written] = first_init["destinations"]
        assert (written["path"], written["id"]) == (destination.path(), destination.id)
        assert second_init["destinations"] == [Spec.reference(destination.id)]

    def test_a_pinned_init_that_built_no_component_is_a_spec_error(self):
        spec = Spec(
            path=OptionsWidget.classpath(),
            init={
                "options": {"nested": {"orders": {"ref": "o"}}},
            },
        )
        with pytest.raises(SpecError, match=r"no component was built for .* under 'orders'"):
            spec.reconstruct()


class TestSpecDocuments:
    """A spec file may hold several YAML documents."""

    def test_all_from_file_loads_every_document(self, tmp_path):
        file = tmp_path / "specs.yaml"
        path = FakeSerializable().path()
        file.write_text(f"path: {path}\ninit: {{text: one}}\n---\npath: {path}\ninit: {{text: two}}\n")
        specs = Spec.all_from_file(file)
        assert [spec.init["text"] for spec in specs if spec.init] == ["one", "two"]

    def test_from_file_rejects_a_multi_document_file(self, tmp_path):
        file = tmp_path / "specs.yaml"
        path = FakeSerializable().path()
        file.write_text(f"path: {path}\n---\npath: {path}\n")
        with pytest.raises(SpecError, match="exactly one document"):
            Spec.from_file(file)


# -- build_class ---------------------------------------------------------------


@il.source(normalizer=Normalizer(snake_case_digits=True), dataset="custom_ds")
class DecoratedSource(il.Source):
    """Class-based source with decorator-provided field defaults."""

    @il.asset
    def my_asset(self) -> list:
        return []


class TestBuildClass:
    """Decorator field args must become real pydantic field defaults.

    Regression: the class builder used a plain ``setattr`` on
    already-built pydantic classes, which left ``model_fields`` (and every
    instance) on the old default — source-level normalizers silently never
    applied in production.
    """

    def test_field_defaults_reach_instances(self):
        src = DecoratedSource(id="s")
        assert src.normalizer is not None
        assert src.normalizer.snake_case_digits is True
        assert src.dataset == "custom_ds"

    def test_assets_inherit_source_normalizer(self):
        src = DecoratedSource(id="s")
        assert src.assets[0].normalizer is src.normalizer

    def test_model_fields_default_updated(self):
        assert DecoratedSource.model_fields["normalizer"].default is not None

    def test_parent_class_default_untouched(self):
        """The FieldInfo is copied — the base Source default must stay None."""
        assert Source.model_fields["normalizer"].default is None

    def test_explicit_instance_value_still_wins(self):
        override = Normalizer(snake_case_digits=False)
        src = DecoratedSource(id="s", normalizer=override)
        assert src.normalizer is override

    def test_a_class_body_key_survives_decorator_field_defaults(self):
        # The field defaults build a new class over the declaration; it must
        # not re-derive the key from the class name.
        @il.source(dataset="raw")
        class FakeExplicitKeySource(il.Source):
            key = "explicit_key"

        assert FakeExplicitKeySource.key == "explicit_key"
        assert FakeExplicitKeySource().dataset == "raw"

    def test_a_decorator_key_wins_over_the_class_body_key(self):
        @il.source(key="decorator_key", dataset="raw")
        class FakeTwoKeySource(il.Source):
            key = "body_key"

        assert FakeTwoKeySource.key == "decorator_key"

    def test_without_a_declared_key_the_name_is_derived(self):
        @il.source(dataset="raw")
        class FakeUnkeyedSource(il.Source):
            pass

        assert FakeUnkeyedSource.key == "fake_unkeyed_source"

    def test_a_genuine_subclass_still_derives_its_own_key(self):
        class FakeKeyedSource(il.Source):
            key = "keyed"

        class FakeChildSource(FakeKeyedSource):
            pass

        assert FakeChildSource.key == "fake_child_source"

    # -- Spec.dump_value -----------------------------------------------------------

    def test_a_class_body_key_survives_a_decorator_classvar(self):
        @il.connection(name="Search Ads 360")
        class FakeSearchAds360Connection(il.Connection):
            key = "search_ads_360_connection"

        assert FakeSearchAds360Connection.key == "search_ads_360_connection"

    def test_a_decorated_subclass_round_trips(self):
        instance = FakeRoundTripDestination()

        restored = il.Destination.from_spec(instance.to_spec())

        assert FakeRoundTripDestination.__bases__[0].__name__ == "FakeRoundTripDestination"
        assert type(restored) is FakeRoundTripDestination
        assert Serializable.resolve_path(FakeRoundTripDestination.classpath()) is FakeRoundTripDestination


class TestDumpSpecValue:
    """Serializable values must survive the spec round-trip with their class.

    Regression: normalizers (then dataclasses) were dumped as bare dicts, so
    reconstruction coerced them into the field's base annotation type, losing
    the concrete subclass (``DataFrameNormalizer`` degraded to ``Normalizer``
    across the host → child-pod boundary). Normalizer is Serializable now, so
    it serializes as a reconstructible spec like everything else.
    """

    def test_normalizer_dumps_as_reconstructible_spec(self):
        n = Normalizer(snake_case_digits=True, column_overrides={"rawName": "raw_name"})
        dumped = Spec.dump_value(n)
        assert dumped["path"].endswith("Normalizer")
        assert dumped["init"]["snake_case_digits"] is True

    def test_normalizer_roundtrip_preserves_class_and_config(self):
        n = Normalizer(snake_case_digits=True, flatten_max_level=2)
        dumped = Spec.dump_value(n)
        rebuilt: Any = Spec(path=dumped["path"], init=dumped["init"]).reconstruct()
        assert type(rebuilt) is Normalizer
        assert rebuilt.snake_case_digits is True
        assert rebuilt.flatten_max_level == 2

    def test_scalars_and_containers_unchanged(self):
        assert Spec.dump_value([1, "a", {"k": 2}]) == [1, "a", {"k": 2}]

    def test_component_dumps_as_spec(self):
        @il.asset
        def some_asset() -> list:
            return []

        dumped = Spec.dump_value(some_asset(id="a1"))
        assert dumped["id"] == "a1"
        assert "path" in dumped


class TestSortSettings:
    """A decorator's settings, sorted by the class they configure."""

    def test_a_classvar_stays_a_value_and_is_not_annotated(self):
        entries, annotations = il.Asset._sort_settings({"tags": ["Report"]})

        assert entries == {"tags": ["Report"]}
        assert annotations == {}

    def test_a_field_default_keeps_the_field_metadata(self):
        entries, annotations = il.Source._sort_settings({"dataset": "raw"})

        info = entries["dataset"]
        assert info.default == "raw"
        assert info.description == il.Source.model_fields["dataset"].description
        assert annotations == {"dataset": il.Source.model_fields["dataset"].annotation}

    def test_an_unknown_name_lists_the_accepted_ones(self):
        with pytest.raises(TypeError, match=r"Asset does not accept 'nope'") as error:
            il.Asset._sort_settings({"nope": 1})

        assert "'tags'" in str(error.value)
        assert "'dataset'" in str(error.value)

    def test_an_unknown_name_names_the_subclass_declaring_it(self):
        with pytest.raises(
            TypeError, match=r"Connection does not accept 'oauth'.*'oauth' is a setting of OAuthConnection"
        ):
            il.Connection._sort_settings({"oauth": None})

    def test_a_name_both_a_classvar_and_a_field_is_refused(self):
        class FakeSetting(Serializable):
            """Declares a setting."""

            label: ClassVar[str] = ""

        with pytest.warns(UserWarning, match=r"shadows an attribute"):

            class FakeAmbiguous(FakeSetting):
                """Redeclares the setting as a field."""

                label: str = "field-default"  # ty: ignore[incompatible-attribute-override]

        with pytest.raises(TypeError, match=r"FakeAmbiguous declares 'label' both as a ClassVar and a field"):
            FakeAmbiguous._sort_settings({"label": "Given"})


class TestFromInit:
    def test_a_plain_serializable_is_built_from_its_init(self):
        context = SerializationContext()

        normalizer = Normalizer.from_init({"flatten_max_level": 2}, context)

        assert normalizer.flatten_max_level == 2
        assert context.components == {}
