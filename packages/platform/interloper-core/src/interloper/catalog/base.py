"""Catalog: flat registry of all component definitions keyed by component key.

Registration is two sections of the installed packages' extension
manifests, and nothing else:

- ``kinds``: what kinds exist, one entry per kind, naming its anchor class
  (read by `interloper.KINDS`).
- ``components``: what component classes exist, every concrete component an
  installed package provides, framework classes included (core declares its
  cron job, hooks and CSV destination here, the same way
  ``interloper-assets`` declares its connectors). An entry names a component class, or a module whose public
  component classes are all declared. One entry that fails to import is
  skipped and recorded, never failing the catalog.

Installation defines the *declared universe*; the ``catalog.include`` setting
narrows it to what a deployment *enables*. An enabled catalog holds the
configured components, everything they depend on (the target class of every
relation they declare and, for sources, of every relation their assets
declare, transitively) and the framework's own components (the ``interloper`` package's jobs and hooks,
present in every catalog). No configured paths means the whole universe.
Kind anchors are framework, not content: they live in the registry and never
appear in the catalog.

Usage:

```py
import interloper as il

catalog = il.Catalog.from_settings()   # the enabled subset, or the universe
catalog = il.Catalog.discover()        # the declared universe
```
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Iterable
from functools import cache, cached_property
from types import ModuleType
from typing import Any

from pydantic import BaseModel, Field

from interloper.component import KINDS, Component, ComponentDefinition, Relation
from interloper.errors import ConfigError
from interloper.hook.base import Hook
from interloper.job.base import Job
from interloper.registry import Registry
from interloper.settings import CatalogSettings
from interloper.source.base import Source, SourceDefinition

logger = logging.getLogger(__name__)

DECLARATIONS: Registry[Any] = Registry("components")


class Catalog(BaseModel):
    """Catalog of all component definitions."""

    components: dict[str, ComponentDefinition] = Field(default_factory=dict)

    # -- Lookup & export -------------------------------------------------------

    def get(self, key: str) -> ComponentDefinition | None:
        """Look up a component definition by key.

        A bare key names a catalog entry. A source's assets are not entries:
        they are declared inside their source, so one is named by its
        qualified key (``source.asset``, the form ``Component.qualified_key``
        produces) and resolves only through that source's declaration, to the
        concrete `AssetDefinition` carrying the composite import path,
        the partitioning and the relations.

        Args:
            key: The bare or qualified component key.

        Returns:
            The component definition, or ``None`` when the key does not
            resolve, including a qualified key whose source does not resolve
            or does not declare the asset.
        """
        source_key, dot, asset_key = key.rpartition(".")
        if not dot:
            return self.components.get(key)
        source = self.components.get(source_key)
        if isinstance(source, SourceDefinition):
            for asset in source.assets:
                if asset.key == asset_key:
                    return asset
        return None

    def vocabulary(self, kind: str, key: str) -> dict[str, Relation]:
        """The relation vocabulary governing a persisted component row.

        The class definition is authoritative; a concrete class may extend
        its anchor's vocabulary (``TriggerHook`` adds ``targets``). The
        kind's anchor is the fallback when the key does not resolve to a
        matching definition (drifted keys), keeping validation fail-closed on
        the kind's shared minimum.

        Args:
            kind: The row's component kind.
            key: The row's bare or qualified catalog key; a source-owned
                asset's declaration carries its relations.

        Returns:
            The declared relations keyed by name.
        """
        definition = self.get(key)
        if definition is not None and definition.kind == kind:
            return definition.relations
        return KINDS[kind].relations

    def to_paths(self) -> list[str]:
        """Extract the import paths of all components in the catalog.

        Useful for passing the catalog across process boundaries (e.g. to
        a Docker container via env var) without serializing the full
        definitions.

        Returns:
            Sorted list of fully qualified import paths.
        """
        return sorted(definition.path for definition in self.components.values())

    def dump(self) -> dict[str, dict[str, Any]]:
        """Serialize all definitions to JSON-compatible dicts.

        Returns:
            Mapping from component key to serialized definition.
        """
        return {key: definition.model_dump(mode="json") for key, definition in self.components.items()}

    @cached_property
    def document(self) -> bytes:
        """The catalog as compact JSON, serialised once.

        A catalog is built when its process starts and its definitions do not
        change afterwards, so these bytes stand for it as long as it lives.
        Serialising every definition again for each reader is what this
        spares.

        Returns:
            What `dump` returns, as UTF-8 JSON.
        """
        return json.dumps(self.dump(), ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()

    @cached_property
    def digest(self) -> str:
        """The name of this catalog's content: two catalogs holding the same definitions share it.

        Returns:
            The SHA-256 of `document`, in hexadecimal.
        """
        return hashlib.sha256(self.document).hexdigest()

    # -- Construction ----------------------------------------------------------

    @classmethod
    def from_paths(cls, paths: list[str]) -> Catalog:
        """Build a catalog enabling the components at *paths*.

        Args:
            paths: Fully qualified import paths to the enabled component
                classes: a deployment's ``catalog.include`` setting, or a
                ``to_paths()`` list crossing a process boundary. Paths that
                fail to import are skipped with a warning.

        Returns:
            Catalog of the listed components, their dependencies and the
            framework's own components.
        """
        from interloper.utils.imports import import_from_path

        classes: list[type[Component]] = []
        for path in paths:
            try:
                loaded = import_from_path(path)
            except (ImportError, AttributeError) as exception:
                logger.warning("Failed to import component '%s': %s", path, exception)
                continue
            if isinstance(loaded, type) and issubclass(loaded, Component):
                classes.append(loaded)

        return cls.from_assets(classes)

    @classmethod
    def from_settings(cls) -> Catalog:
        """Load the catalog a deployment enables.

        The ``catalog.include`` setting lists the enabled import paths; when
        it is empty, the catalog is the whole declared universe.

        Returns:
            Catalog of all enabled component definitions.
        """
        include = CatalogSettings.get().include
        if include:
            return cls.from_paths(include)
        return cls.discover()

    def including(self, components: Iterable[type[Component]]) -> Catalog:
        """Build a catalog enabling these component classes on top of this one.

        Args:
            components: The classes to add, with their dependencies.

        Returns:
            A new catalog; this one is left as it is. A class whose key this
            catalog already holds replaces that definition.
        """
        return Catalog(components={**self.components, **Catalog.from_assets(components).components})

    # TODO: rename to from_components
    @classmethod
    def from_assets(cls, sources_or_assets: Iterable[type[Component]]) -> Catalog:
        """Build a catalog enabling the given component classes.

        Args:
            sources_or_assets: The enabled component classes, typically
                sources and assets, but any component kind is accepted.

        Returns:
            Catalog of the given components, their dependencies and the
            framework's own components.
        """
        definitions = cls._definitions_from(cls._with_dependencies(sources_or_assets))
        for key, definition in cls._framework_definitions().items():
            definitions.setdefault(key, definition)
        return cls(components=definitions)

    @classmethod
    def discover(cls) -> Catalog:
        """Load the declared universe from the manifests' ``components`` sections.

        Cheap to call repeatedly: installed manifests cannot change at
        runtime, so the scan and the class imports behind it are cached for
        the process and only the mapping is rebuilt.

        Returns:
            Catalog of every component declared by every installed package.
        """
        return cls(components=dict(cls._declared_definitions()))

    # -- Internals -------------------------------------------------------------

    @classmethod
    def _declared_classes(cls) -> tuple[type[Component], ...]:
        """Component classes declared under the manifests' ``components`` sections.

        Each entry names a component class directly, or a module whose public
        attributes are scanned for component classes.

        Returns:
            Every declared component class.
        """
        classes: list[type[Component]] = []
        for loaded in DECLARATIONS.values():
            if isinstance(loaded, ModuleType):
                for attribute_name in dir(loaded):
                    member = getattr(loaded, attribute_name)
                    if isinstance(member, type) and issubclass(member, Component):
                        classes.append(member)
            elif isinstance(loaded, type) and issubclass(loaded, Component):
                classes.append(loaded)
        return tuple(classes)

    @classmethod
    def _with_dependencies(cls, components: Iterable[type[Component]]) -> list[type[Component]]:
        """Close *components* over what they depend on.

        A component's dependencies are the target classes of the relations it
        declares. A source's assets are not catalog entries (they are reached
        through their source), but their dependencies are the source's too.
        The walk is transitive: a connection's own relations come along too.

        Args:
            components: The explicitly enabled component classes.

        Returns:
            The enabled classes followed by their dependencies, each once, in
            discovery order.
        """
        closed: list[type[Component]] = []
        pending = list(components)
        while pending:
            component = pending.pop(0)
            if component in closed:
                continue
            closed.append(component)
            pending.extend(cls._dependencies_of(component))
            if issubclass(component, Source):
                for asset_type in component.asset_types:
                    pending.extend(cls._dependencies_of(asset_type))
        return closed

    @classmethod
    def _dependencies_of(cls, component: type[Component]) -> list[type[Component]]:
        """The component classes *component* directly depends on.

        A relation declared by key list rather than by class (the narrowed
        ``destinations`` of a source, say) names no target class and so pulls
        nothing into the closure: the keys are resolved against the catalog's
        own entries, not imported from the declaration.

        Args:
            component: The class whose declared relations are read.

        Returns:
            The target class of every relation that names one, in declaration
            order.
        """
        return [relation.target for relation in component.relations.values() if relation.target is not None]

    @classmethod
    def _definitions_from(cls, components: Iterable[type[Component]]) -> dict[str, ComponentDefinition]:
        """Build definitions from component classes.

        Every class self-describes through ``definition()``; nothing is walked,
        inferred, or registered; the catalog contains exactly what was
        declared, and kinds must already be registered when it loads.

        Args:
            components: The component classes to define; non-component entries
                are skipped, and the first definition per key wins.

        Returns:
            Mapping from component key to definition.

        Raises:
            ConfigError: If a declared component's kind has no registered
                anchor: declare it in a manifest's ``kinds`` section.
        """
        definitions: dict[str, ComponentDefinition] = {}
        for component in components:
            if not (isinstance(component, type) and issubclass(component, Component)):
                continue
            if component.kind not in KINDS:
                raise ConfigError(
                    f"Component '{component.key}' declares kind '{component.kind}', which is not registered, "
                    "declare its anchor in a manifest's 'kinds' section"
                )
            definitions.setdefault(component.key, component.definition())
        return definitions

    @classmethod
    @cache
    def _declared_definitions(cls) -> dict[str, ComponentDefinition]:
        """Definitions of the declared universe (cached).

        Returns:
            Mapping from component key to definition.
        """
        return cls._definitions_from(cls._declared_classes())

    @classmethod
    @cache
    def _framework_definitions(cls) -> dict[str, ComponentDefinition]:
        """Definitions of the framework's own jobs and hooks (cached).

        The framework is the ``interloper`` package: its jobs and hooks are
        infrastructure every deployment runs on, not content a deployment
        curates, so they are present in every catalog. Anything else it
        declares, such as the CSV destination, is content like any package's.

        Returns:
            Mapping from component key to definition.
        """
        return cls._definitions_from(
            component
            for component in cls._declared_classes()
            if component.__module__.partition(".")[0] == "interloper" and issubclass(component, (Job, Hook))
        )
