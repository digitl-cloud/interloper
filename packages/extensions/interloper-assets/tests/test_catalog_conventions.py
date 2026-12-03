"""Conventions every component in the catalog follows, checked over the whole catalog at once.

A component's docstring is product copy (rule 7 of
``.claude/rules/python-style.md``): it becomes the component's description in
the app and its table's description in BigQuery, so it reads as prose and
carries no ``Args:``, ``Returns:``, ``Yields:`` or ``Raises:`` section.

Entity assets are dimension snapshots, so they are snapshot-partitioned: the
partition is the day the run observed the vendor, never the run's window
(rule 2 of ``.claude/rules/assets.md``). The BigQuery
destination requires the partition column to exist on the schema, as a date,
so every time- or snapshot-partitioned schema must declare it.

Field types follow rule 3 of ``.claude/rules/assets.md``: a field whose name
says what its value is (an identifier, an instant, a day, an amount) carries
the matching type. A field that deliberately does not is listed in
``EXCEPTIONS`` with the reason, and an exception nothing needs any more fails.

Star schema views follow rule 2 of ``.claude/rules/star-schema.md``: each
platform publishes the columns it fills, under the shared vocabulary's names
and types, in the vocabulary's order and before its own extras.
"""

from __future__ import annotations

import datetime as dt
import fnmatch
import inspect
import re
from collections.abc import Iterator

import interloper as il
from interloper.schema import FieldSpec
from interloper.semantics import ColumnSemantics, semantics_of
from interloper.source import Source

import interloper_assets

# The demo source is a test fixture, exempt from asset conventions.
_EXEMPT_SOURCES = {"DemoSource"}

_LOCAL_SCHEDULE = "local wall clock with the account's UTC offset; a timestamp would keep only the UTC instant"
_GA4_EXPORT = "mirrors GA4's own BigQuery export schema"

EXCEPTIONS: dict[str, str] = {
    "FacebookAds.adsets.start_time": _LOCAL_SCHEDULE,
    "FacebookAds.adsets.end_time": _LOCAL_SCHEDULE,
    "FacebookAds.campaigns.start_time": _LOCAL_SCHEDULE,
    "FacebookAds.campaigns.stop_time": _LOCAL_SCHEDULE,
    "GoogleAnalytics4Export.events.event_date": _GA4_EXPORT,
    "GoogleAnalytics4Export.events.event_timestamp": _GA4_EXPORT,
}

_SECTION = re.compile(r"^\s*(Args|Returns|Yields|Raises):\s*$", re.MULTILINE)

_IDENTIFIER = re.compile(r"(^|_)id$")
_INSTANT = re.compile(r"(_at|timestamp)$")
_TIME = re.compile(r"_time$")
_DAY = re.compile(r"^(date|day)$|_date$")
_AMOUNT = re.compile(r"(^|_)(amount|balance|budget|cap|cost|price|revenue|spend)$")

_ATTRIBUTES = {
    "budget": float,
    "budget_type": str,
    "start_date": dt.date,
    "end_date": dt.date,
    "created_at": dt.datetime,
    "updated_at": dt.datetime,
    "as_of_date": dt.date,
}
VOCABULARY: dict[str, dict[str, type]] = {
    "fact_campaign_performance": {
        "date": dt.date,
        "account_id": str,
        "campaign_id": str,
        "impressions": int,
        "clicks": int,
        "cost": float,
        "currency": str,
        "conversions": int,
        "conversion_value": float,
        "purchases": int,
        "revenue": float,
    },
    "dim_accounts": {"account_id": str, "account_name": str, "currency": str, "timezone": str, "as_of_date": dt.date},
    "dim_campaigns": {
        "campaign_id": str,
        "account_id": str,
        "campaign_name": str,
        "status": str,
        "objective": str,
        "campaign_type": str,
        **_ATTRIBUTES,
    },
    "dim_ad_groups": {
        "ad_group_id": str,
        "campaign_id": str,
        "account_id": str,
        "ad_group_name": str,
        "status": str,
        **_ATTRIBUTES,
    },
    "dim_ads": {
        "ad_id": str,
        "ad_group_id": str,
        "campaign_id": str,
        "account_id": str,
        "ad_name": str,
        "status": str,
        "created_at": dt.datetime,
        "updated_at": dt.datetime,
        "as_of_date": dt.date,
    },
}


def _count(comparable: bool) -> ColumnSemantics:
    return ColumnSemantics("metric", "count", comparable, "sum")


def _money(comparable: bool) -> ColumnSemantics:
    return ColumnSemantics("metric", "money", comparable, "sum")


def _dimension(comparable: bool) -> ColumnSemantics:
    return ColumnSemantics("dimension", None, comparable, None)


SEMANTICS: dict[str, dict[str, ColumnSemantics]] = {
    "fact_campaign_performance": {
        **dict.fromkeys(("impressions", "clicks", "purchases"), _count(True)),
        **dict.fromkeys(("cost", "revenue"), _money(True)),
        "conversions": _count(False),
        "conversion_value": _money(False),
        **dict.fromkeys(("date", "account_id", "campaign_id", "currency"), _dimension(True)),
    },
    "dim_campaigns": {
        **dict.fromkeys(("campaign_id", "campaign_name"), _dimension(True)),
        **dict.fromkeys(("status", "objective", "campaign_type"), _dimension(False)),
    },
    "dim_accounts": dict.fromkeys(("account_id", "account_name", "currency"), _dimension(True)),
}
KEYS = {
    "fact_campaign_performance": ["date", "account_id", "campaign_id"],
    "dim_accounts": ["account_id", "as_of_date"],
    "dim_campaigns": ["campaign_id", "account_id", "as_of_date"],
    "dim_ad_groups": ["ad_group_id", "campaign_id", "account_id", "as_of_date"],
    "dim_ads": ["ad_id", "ad_group_id", "campaign_id", "account_id", "as_of_date"],
}


def _catalog_sources() -> list[type[Source]]:
    sources = []
    for name in dir(interloper_assets):
        obj = getattr(interloper_assets, name)
        if inspect.isclass(obj) and issubclass(obj, Source) and obj is not Source and name not in _EXEMPT_SOURCES:
            sources.append(obj)
    return sources


def _descriptions() -> Iterator[tuple[str, str]]:
    for name in dir(interloper_assets):
        component = getattr(interloper_assets, name)
        if not (inspect.isclass(component) and issubclass(component, il.Component)):
            continue
        definition = component.definition()
        yield definition.key, definition.description
        if isinstance(definition, il.SourceDefinition):
            for asset in definition.assets:
                yield f"{definition.key}.{asset.key}", asset.description


def _fields() -> Iterator[tuple[str, FieldSpec]]:
    for source in _catalog_sources():
        for asset_type in source.asset_types:
            if asset_type.schema is None:
                continue
            for spec in asset_type.schema.field_specs():
                yield f"{source.__name__}.{asset_type.key}.{spec.name}", spec


def _star_schema_views() -> Iterator[tuple[str, str, list[FieldSpec]]]:
    for source in _catalog_sources():
        if not source.__name__.endswith("StarSchema"):
            continue
        for asset_type in source.asset_types:
            if asset_type.key in VOCABULARY and asset_type.schema is not None:
                yield f"{source.__name__}.{asset_type.key}", asset_type.key, asset_type.schema.field_specs()


def _breaks_a_rule(spec: FieldSpec) -> bool:
    name, kind = spec.name, spec.type
    return (
        (_IDENTIFIER.search(name) is not None and kind is not str)
        or (_INSTANT.search(name) is not None and kind is not dt.datetime)
        or (_TIME.search(name) is not None and kind is str)
        or (_DAY.search(name) is not None and kind not in (dt.date, dt.datetime))
        or (_AMOUNT.search(name) is not None and kind is str)
    )


def _excepted(path: str) -> bool:
    return any(fnmatch.fnmatchcase(path, pattern) for pattern in EXCEPTIONS)


def _describe(path: str, spec: FieldSpec) -> str:
    kind = spec.type.__name__ if isinstance(spec.type, type) else str(spec.type)
    return f"{path}: {kind}"


def test_no_description_carries_a_docstring_section():
    misses = [key for key, description in _descriptions() if _SECTION.search(description)]
    assert not misses, (
        "component docstrings ship as descriptions; write a caveat as prose, never as an "
        "Args/Returns/Yields/Raises section:\n" + "\n".join(misses)
    )


def test_every_entity_asset_is_snapshot_partitioned_on_date():
    checked = 0
    for source in _catalog_sources():
        for asset_type in source.asset_types:
            if "Entity" not in (asset_type.tags or []):
                continue
            checked += 1
            partitioning = asset_type.partitioning
            assert isinstance(partitioning, il.SnapshotPartitionConfig), (
                f"{source.__name__}.{asset_type.key} is an Entity asset without snapshot partitioning"
            )
            assert partitioning.column == "date", (
                f"{source.__name__}.{asset_type.key} must partition on 'date', not {partitioning.column!r}"
            )
            schema = asset_type.schema
            assert schema is not None and "date" in schema.model_fields, (
                f"{source.__name__}.{asset_type.key}: schema {schema and schema.__name__} lacks the 'date' column"
            )
            assert schema.model_fields["date"].annotation == (dt.date | None), (
                f"{source.__name__}.{asset_type.key}: 'date' must be typed dt.date | None"
            )
    assert checked >= 18, f"expected at least 18 entity assets in the catalog, found {checked}"


def test_every_partition_column_is_a_declared_date():
    misses = []
    for source in _catalog_sources():
        for asset_type in source.asset_types:
            partitioning = asset_type.partitioning
            if not isinstance(partitioning, il.TimePartitionConfig) or asset_type.schema is None:
                continue
            types = {spec.name: spec.type for spec in asset_type.schema.field_specs()}
            if types.get(partitioning.column) is not dt.date:
                misses.append(
                    f"{source.__name__}.{asset_type.key}.{partitioning.column}: {types.get(partitioning.column)}"
                )
    assert not misses, "partition columns not declared as dt.date:\n" + "\n".join(misses)


def test_field_types_match_what_their_names_say():
    misses = [_describe(path, spec) for path, spec in _fields() if _breaks_a_rule(spec) and not _excepted(path)]
    assert not misses, (
        "ids must be str, *_at/*timestamp dt.datetime, *_time never str, days dt.date, amounts never str "
        "(add a reasoned EXCEPTIONS entry only for a deliberate exception):\n" + "\n".join(misses)
    )


def test_every_exception_is_still_needed():
    breaking = [path for path, spec in _fields() if _breaks_a_rule(spec)]
    stale = [pattern for pattern in EXCEPTIONS if not any(fnmatch.fnmatchcase(path, pattern) for path in breaking)]
    assert not stale, "EXCEPTIONS entries no field needs any more:\n" + "\n".join(stale)


def test_star_schema_views_use_the_shared_vocabulary():
    misses, checked = [], 0
    for path, view, specs in _star_schema_views():
        checked += 1
        vocabulary = VOCABULARY[view]
        names = [spec.name for spec in specs]
        shared = [name for name in names if name in vocabulary]
        if missing := [key for key in KEYS[view] if key not in names]:
            misses.append(f"{path}: lacks its keys {missing}")
        if names[: len(shared)] != sorted(shared, key=list(vocabulary).index):
            misses.append(f"{path}: {names} must list {list(vocabulary)} first, in that order, then its extras")
        misses.extend(
            _describe(f"{path}.{spec.name}", spec)
            for spec in specs
            if spec.name in vocabulary and spec.type is not vocabulary[spec.name]
        )
    assert checked >= 30, f"expected the five contracted views of at least six star schemas, found {checked}"
    assert not misses, "star schema views off the shared vocabulary:\n" + "\n".join(misses)


def test_every_star_schema_is_discriminated_like_the_platform_it_reads():
    sources = {source.key: source for source in _catalog_sources()}
    stars = [source for source in sources.values() if source.__name__.endswith("StarSchema")]
    assert len(stars) == 7
    for star in stars:
        (platform,) = star.relations[il.UPSTREAM].keys
        field = sources[platform].discriminator_field()
        assert field is not None and star.discriminator_field() == field, star.__name__
        assert star.model_fields[field].default is None, star.__name__


def test_star_schema_columns_declare_contract_semantics():
    misses, checked = [], 0
    for source in _catalog_sources():
        if not source.__name__.endswith("StarSchema"):
            continue
        for asset_type in source.asset_types:
            expected = SEMANTICS.get(asset_type.key)
            if expected is None or asset_type.schema is None:
                continue
            checked += 1
            declared = semantics_of(asset_type.schema)
            for spec in asset_type.schema.field_specs():
                if spec.name not in expected:
                    continue
                path = f"{source.__name__}.{asset_type.key}.{spec.name}"
                if declared.get(spec.name) != expected[spec.name]:
                    misses.append(f"{path}: expected {expected[spec.name]}, declared {declared.get(spec.name)}")
    assert checked >= 18, f"expected three contracted views on at least six star schemas, found {checked}"
    assert not misses, "star schema columns off the recipe semantics contract:\n" + "\n".join(misses)
