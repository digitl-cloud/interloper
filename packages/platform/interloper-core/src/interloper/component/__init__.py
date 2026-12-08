"""Component: the fundamental building block of the framework, and its relations."""

from interloper.component.base import (
    KINDS,
    Component,
    ComponentDefinition,
)
from interloper.component.decorator import Decorator
from interloper.component.maturity import Maturity
from interloper.component.ref import ComponentRef
from interloper.component.relation import UPSTREAM, ComponentIdentity, Relation, unwrap_optional

__all__ = [
    "KINDS",
    "UPSTREAM",
    "Component",
    "ComponentDefinition",
    "ComponentIdentity",
    "ComponentRef",
    "Decorator",
    "Maturity",
    "Relation",
    "unwrap_optional",
]
