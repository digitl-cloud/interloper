"""Conventions every model of the platform follows, checked over the whole platform at once.

A component is named by one reference and a relation by one edge (point 6 of the
layering rule): a model that carries a component never spells out its ``id``,
``kind`` and ``key``, nor flattens them into ``<x>_id`` beside ``<x>_kind``,
``<x>_key`` or ``<x>_name``, and a model that carries a relation never spells
out ``from_id`` and ``to_id``. It nests ``ComponentRef`` or ``Edge`` instead.

The walk imports every module of ``interloper_db``, ``interloper_api`` and
``interloper_toolkit`` and reads each pydantic model, dataclass, named tuple and
typed dict it defines.
Out of reach are the Alembic scripts (``env.py`` migrates on import), SQLModel
tables (a row is not a wire shape), ``PageQuery`` subclasses (a filter names the
columns it filters on) and the reference types themselves. A model that
legitimately spells the shape out is listed in ``ALLOWED`` with the reason, and
an entry nothing needs any more fails. An input naming a component to be
written is allow-listed: it declares the fields that create the component.
"""

from __future__ import annotations

import dataclasses
import importlib
import pkgutil
from collections.abc import Iterator
from typing import TYPE_CHECKING, NamedTuple, cast, is_typeddict

import interloper_db
import interloper_toolkit
from interloper_db import PageQuery
from interloper_db.store.collection import ComponentRef
from interloper_db.store.relations import Edge
from pydantic import BaseModel

import interloper_api

if TYPE_CHECKING:
    from _typeshed import DataclassInstance

PACKAGES = (interloper_db, interloper_api, interloper_toolkit)
SKIPPED = ("interloper_db.migrations",)
REFERENCE_TYPES = (ComponentRef, Edge)

_HISTORY = "history: the key as written when the row was, kept through a rename or a delete"
_TO_BE_WRITTEN = "a component to be written: the fields that create it, not a reference to a stored one"

ALLOWED: dict[str, str] = {
    "interloper_api.routes.runs.EventResponse": _HISTORY,
    "interloper_api.routes.executions.ExecutionResponse": _HISTORY,
    "interloper_toolkit.models.EventRecord": _HISTORY,
    "interloper_api.routes.components.ComponentResponse": "the component itself with its config, not a reference to it",
    "interloper_db.store.components.declaration.Declaration": _TO_BE_WRITTEN,
    "interloper_api.routes.components.ComponentCreateRequest": _TO_BE_WRITTEN,
    "interloper_toolkit.models.ConnectionSetup": _TO_BE_WRITTEN,
}

_FLATTENED_SUFFIXES = ("kind", "key", "name")


def _models() -> Iterator[type]:
    """Yield each model the rule reads, across the platform's packages.

    Yields:
        Each pydantic model, dataclass, named tuple or typed dict defined in a walked module, minus SQLModel
        tables, ``PageQuery`` subclasses and subclasses of ``REFERENCE_TYPES``.
    """
    for package in PACKAGES:
        for info in pkgutil.walk_packages(package.__path__, f"{package.__name__}."):
            if info.name.startswith(SKIPPED):
                continue
            module = importlib.import_module(info.name)
            for value in vars(module).values():
                if not isinstance(value, type) or value.__module__ != module.__name__:
                    continue
                if not (
                    issubclass(value, (BaseModel, tuple)) or dataclasses.is_dataclass(value) or is_typeddict(value)
                ):
                    continue
                if issubclass(value, tuple) and not hasattr(value, "_fields"):
                    continue
                if hasattr(value, "__table__") or issubclass(value, (PageQuery, *REFERENCE_TYPES)):
                    continue
                yield value


def _path(model: type) -> str:
    """Name a model the way ``ALLOWED`` keys it.

    Args:
        model: The model class.

    Returns:
        Its module and qualified name, dot-joined.
    """
    return f"{model.__module__}.{model.__qualname__}"


def _fields(model: type) -> set[str]:
    """Read the field names a model declares.

    Args:
        model: A pydantic model, a dataclass, a named tuple or a typed dict.

    Returns:
        The declared field names.
    """
    if issubclass(model, BaseModel):
        return set(model.model_fields)
    if issubclass(model, tuple) and hasattr(model, "_fields"):
        return set(cast("type[NamedTuple]", model)._fields)
    if is_typeddict(model):
        return set(model.__annotations__)
    return {field.name for field in dataclasses.fields(cast("type[DataclassInstance]", model))}


def _shapes(fields: set[str]) -> list[str]:
    """Name the reference or edge shapes a set of fields spells out.

    Args:
        fields: Declared field names.

    Returns:
        One entry per shape found: a reference spelled out, each ``<x>_*`` flattened, an edge spelled out.
    """
    shapes = []
    if {"id", "kind", "key"} <= fields:
        shapes.append("a reference spelled out")
    for field in sorted(fields):
        prefix = field.removesuffix("_id")
        if prefix != field and any(f"{prefix}_{suffix}" in fields for suffix in _FLATTENED_SUFFIXES):
            shapes.append(f"{prefix}_* flattened")
    if {"from_id", "to_id"} <= fields:
        shapes.append("an edge spelled out")
    return shapes


def test_the_rule_flags_each_shape_it_names() -> None:
    """The rule flags a spelled-out reference, a flattened one and an edge, and nothing else."""

    class Reference(BaseModel):
        id: str
        kind: str
        key: str

    class Flattened(BaseModel):
        component_id: str
        component_name: str

    class Spelled(BaseModel):
        from_id: str
        relation: str
        to_id: str

    class Organisation(BaseModel):
        id: str
        key: str
        name: str

    class Nested(BaseModel):
        component: ComponentRef
        run_id: str

    class Alone(BaseModel):
        asset_id: str

    assert _shapes(_fields(Reference)) == ["a reference spelled out"]
    assert _shapes(_fields(Flattened)) == ["component_* flattened"]
    assert _shapes(_fields(Spelled)) == ["an edge spelled out"]
    assert _shapes(_fields(Organisation)) == []
    assert _shapes(_fields(Nested)) == []
    assert _shapes(_fields(Alone)) == []


def test_no_model_spells_out_a_reference_or_an_edge() -> None:
    """Every model that spells out a reference or an edge is allow-listed."""
    offenders = {
        _path(model): ", ".join(_shapes(_fields(model)))
        for model in _models()
        if _shapes(_fields(model)) and _path(model) not in ALLOWED
    }
    assert not offenders, "\n" + "\n".join(f"{path}: {shapes}" for path, shapes in sorted(offenders.items()))


def test_every_allowed_model_still_needs_it() -> None:
    """Every ``ALLOWED`` entry names a model the walk reads and the rule still flags."""
    flagged = {_path(model) for model in _models() if _shapes(_fields(model))}
    unneeded = sorted(set(ALLOWED) - flagged)
    assert not unneeded, f"no longer needed in ALLOWED: {unneeded}"
