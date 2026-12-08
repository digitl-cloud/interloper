"""Directed Acyclic Graph for operation dependency resolution and execution ordering."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from opentelemetry.trace import StatusCode
from pydantic import BaseModel

from interloper.asset.base import Asset
from interloper.collection import Collection
from interloper.component import Component
from interloper.errors import AssetNotFoundError, CircularDependencyError, DAGError, PartitionError
from interloper.operation import Operation, Workload
from interloper.partitioning import Partition, PartitionWindow
from interloper.runner.results import ExecutionStatus, RunResult
from interloper.serializable import SerializationContext, Spec
from interloper.telemetry import attributes
from interloper.telemetry.tracer import tracer
from interloper.utils import import_from_path

if TYPE_CHECKING:
    from interloper.catalog.base import Catalog


# -- Specs ---------------------------------------------------------------------
class DAGSpec(BaseModel):
    """Serializable representation of a DAG.

    Holds a flat list of component specs which may be either
    `Source` specs (each carrying their
    asset-override map) or individual standalone
    `Asset` specs.  The DAG constructor flattens
    sources back into their asset lists on reconstruction.
    """

    items: list[Spec] = []

    def reconstruct(
        self,
        catalog: Catalog | None = None,
        *,
        collection: Collection | None = None,
    ) -> DAG:
        """Reconstruct the DAG from its spec.

        Each source spec materialises a live source (with its assets
        pre-bound through ``Source.model_post_init``),
        and each standalone asset spec materialises a bare asset.  All
        reconstructed items are then handed to the `DAG`
        constructor which re-infers the dependency graph from the
        preserved asset ids.

        The items are one document, so they build against one shared
        registry: a ``{"ref": id}`` in one item resolves to the component
        another item carries, and the references are bound once every item
        exists.

        Args:
            catalog: Catalog used to resolve ``key`` references, shared
                across all items. Defaults to the settings-configured
                catalog, built lazily.
            collection: The components that exist beyond the document; a
                reference the document does not carry resolves through its
                ``get``, and the DAG built matches its automatic relations
                against it after its own nodes. ``None`` makes such a
                reference an error and matches the nodes only.

        Returns:
            A new DAG instance with the same structure as the original.
        """
        with tracer().start_as_current_span(
            "interloper.dag_spec.reconstruct",
            attributes={attributes.DAG_SPEC_ITEMS: len(self.items)},
        ):
            context = SerializationContext(collection=collection)
            roots = [spec.reconstruct(catalog, context=context) for spec in self.items]
            context.bind()
            return DAG(*roots, collection=collection)  # ty: ignore[invalid-argument-type]


# -- DAG -----------------------------------------------------------------------
class DAG:
    """Directed acyclic graph of operations.

    Edges come from the nodes' own bindings: whatever fills an
    ``asset``-kind relation (see
    `upstream_relations`) is a
    node this one runs after. An automatic relation left unbound is bound to
    what it matches among the DAG's own nodes first, then among its
    collection. The DAG validates every live node's relations
    and provides topological ordering for parallel execution.
    """

    def __init__(self, *items: Workload | type[Workload], collection: Collection | None = None) -> None:
        """Create a DAG from workloads (assets, sources, jobs, ...).

        Args:
            *items: Workload instances or classes to include; each flattens
                into the operations it provides.
            collection: The components the DAG's automatic relations match
                after its own nodes (see `_bind_automatic`); a match the DAG
                does not hold as a node joins it read-only. ``None`` matches
                the nodes only.
        """
        self.operations: list[Operation] = []
        self.operation_map: dict[str, Operation] = {}
        self.predecessors: dict[str, list[str]] = {}
        self.successors: dict[str, list[str]] = {}
        self._build_graph(items, collection)
        self._validate()

    def _build_graph(self, items: tuple[Workload | type[Workload], ...], collection: Collection | None) -> None:
        """Build the dependency graph from the workloads' operations.

        Args:
            items: The DAG's constructor arguments, Workload instances or
                classes; classes are instantiated and every workload is
                flattened into the operations it provides.
            collection: The collection the automatic relations match beyond
                the nodes, ``None`` for the nodes only.

        Raises:
            DAGError: If the input is empty, contains duplicates, or has invalid types.
        """
        if not items:
            raise DAGError("DAG must contain at least one workload")

        for item in items:
            if isinstance(item, type) and issubclass(item, Workload):
                item = item()

            if isinstance(item, Workload):
                self.operations.extend(item.operations())
            else:
                raise DAGError(f"Expected a workload (asset, source, ...), got {type(item)}")

        self.operation_map = {operation.id: operation for operation in self.operations}

        if len(self.operation_map) != len(self.operations):
            seen: set[str] = set()
            duplicates: list[str] = []
            for operation in self.operations:
                if operation.id in seen:
                    duplicates.append(operation.id)
                seen.add(operation.id)
            raise DAGError(f"Duplicate operation id found: {duplicates}")

        self._bind_automatic(collection)
        self._include_read_only_upstreams()

        for operation in self.operations:
            self.successors[operation.id] = []

        for operation in self.operations:
            if not operation.enabled:
                continue

            self.predecessors[operation.id] = []
            for upstream in self._upstream_targets(operation):
                self.predecessors[operation.id].append(upstream.id)
                self.successors[upstream.id].append(operation.id)

    def _upstream_targets(self, operation: Operation) -> list[Asset]:
        """The assets bound to one operation's upstream relations.

        The read builds the refs a binding holds and swaps the instances in
        (see `Component._built_binding`), so reading one operation again
        builds nothing.

        Args:
            operation: The node whose bindings are read.

        Returns:
            Every bound asset, built, ordered by declaration and then by binding.
        """
        targets: list[Component] = []
        for name in operation.upstream_relations():
            targets.extend(operation._built_binding(name))
        # Bind-time validation is what makes the cast sound: only an asset is accepted here.
        return cast("list[Asset]", targets)

    def _bind_automatic(self, collection: Collection | None) -> None:
        """Bind the automatic relations nothing has bound yet.

        For every materializing asset and every `Relation.automatic` relation
        it leaves unbound, the candidates are what `Relation.matches` finds
        in one pool built once for the whole DAG: the DAG's own nodes first,
        then *collection*, where a node the collection also holds counts
        once, as the node. A ``many`` relation binds every candidate and a
        single-valued one the only candidate there is; no candidate leaves
        the relation unbound for `_check_relations` to judge.

        Nothing is built here: whether a relation is bound is read from its
        ids, and a candidate the collection answers as a `ComponentRef` is
        bound as it is, for the first read of the relation to build.

        Binding goes through
        `bind`, so an explicit
        binding is never overwritten, and it writes into the asset instance,
        so one reused across several DAGs keeps its first resolution.

        Args:
            collection: The components matched after the DAG's own nodes;
                ``None`` matches the nodes only.

        Raises:
            DAGError: If a single-valued relation has several candidates; the
                caller has to bind it explicitly.
        """
        pool = Collection(*self.operations, collection=collection)
        for operation in self.operations:
            if not isinstance(operation, Asset) or not operation.enabled:
                continue
            for name, relation in operation.upstream_relations().items():
                if not relation.automatic or operation.bound_ids(name):
                    continue
                candidates = relation.matches(operation, pool)
                if not candidates:
                    continue
                if not relation.many and len(candidates) > 1:
                    named = ", ".join(f"{candidate.qualified_key}#{candidate.id[:8]}" for candidate in candidates)
                    raise DAGError(
                        f"relation '{name}' of asset '{operation.qualified_key}' matches {len(candidates)} "
                        f"assets: {named}; bind '{name}' explicitly."
                    )
                operation.bind(name, *candidates)

    def _include_read_only_upstreams(self) -> None:
        """Add every bound upstream the run itself does not materialize.

        A materializing node reads its upstreams through the DAG's own node
        (see `Asset._upstreams`), so an
        upstream nobody in the run materializes still has to be one: it joins
        as a disabled copy, same id, same bindings, same parent,
        which the runners skip and the dependent reads. Those copies never
        execute, so their own upstreams are not pulled in with them.
        """
        for operation in list(self.operations):
            if not operation.enabled:
                continue
            for upstream in self._upstream_targets(operation):
                if upstream.id in self.operation_map:
                    continue
                read_only = upstream(enabled=False)
                self.operations.append(read_only)
                self.operation_map[read_only.id] = read_only

    # -- Validation ------------------------------------------------------------

    def _validate(self) -> None:
        """Validate the DAG structure."""
        self._check_relations()
        self._check_circular_dependencies()
        self._check_partition_dependencies()

    def _check_relations(self) -> None:
        """Let every live node check its own relations against the DAG's nodes.

        See `validate_relations`;
        the DAG is what can answer whether a bound upstream is actually
        running in this graph.
        """
        nodes = {operation_id: node for operation_id, node in self.operation_map.items() if isinstance(node, Component)}
        for operation in self.operations:
            if operation.enabled and isinstance(operation, Component):
                operation.validate_relations(nodes)

    def _check_circular_dependencies(self) -> None:
        """Check for circular dependencies using DFS.

        Raises:
            CircularDependencyError: If a cycle is detected.
        """
        visited: set[str] = set()
        stack: set[str] = set()

        def has_cycle(node: str) -> bool:
            visited.add(node)
            stack.add(node)
            for neighbor in self.predecessors.get(node, []):
                if neighbor not in visited:
                    if has_cycle(neighbor):
                        return True
                elif neighbor in stack:
                    return True
            stack.remove(node)
            return False

        for operation_id in self.predecessors:
            if operation_id not in visited and has_cycle(operation_id):
                operation = self.operation_map[operation_id]
                raise CircularDependencyError(f"Circular dependency detected involving '{operation.key}'")

    def _check_partition_dependencies(self) -> None:
        """Check partition compatibility along every edge.

        No unpartitioned dependent of a partitioned upstream, and compatible
        partitionings at both ends. Read-only upstreams are included on
        purpose; the read uses the dependent's window against the upstream
        table.

        A dependent that reads no upstream data (``reads_upstream_data`` is
        ``False``) is exempt: it refers to the whole upstream table rather than
        reading a partition of it.

        Raises:
            DAGError: If a non-partitioned operation depends on a partitioned
                one, or if the two ends of an edge do not accept the same
                windows.
        """
        for operation_id, predecessors in self.predecessors.items():
            operation = self.operation_map[operation_id]
            if not operation.reads_upstream_data:
                continue
            for predecessor_id in predecessors:
                upstream = self.operation_map[predecessor_id]
                if upstream.partitioning is not None and operation.partitioning is None:
                    raise DAGError(
                        f"Invalid upstream: partitioned asset '{upstream.key}' "
                        f"cannot be an upstream of non-partitioned asset '{operation.key}'"
                    )
                if (
                    upstream.partitioning is not None
                    and operation.partitioning is not None
                    and not upstream.partitioning.compatible(operation.partitioning)
                ):
                    raise DAGError(
                        f"Invalid upstream: '{upstream.key}' ({upstream.partitioning}) and its dependent "
                        f"'{operation.key}' ({operation.partitioning}) accept different windows; a run has one "
                        "window, so both ends of an edge must accept the same windows."
                    )

    # -- Traversal -------------------------------------------------------------

    def topological_generations(self) -> list[list[Operation]]:
        """Return operations grouped by parallelizable generations.

        Each inner list contains operations that can be executed in parallel.
        Lists are ordered so that all dependencies of a level appear in
        previous levels (Kahn's algorithm).

        Only enabled operations appear in the generations.  Edges from
        disabled operations count as already satisfied, mirroring
        the runners, which mark those nodes as skipped (e.g. the parents
        in a `mini_dag`).

        Returns:
            A list of operation groups ordered by dependency level.

        Raises:
            CircularDependencyError: If a cycle is detected.
        """
        in_degree = {
            key: sum(1 for predecessor in predecessors if predecessor in self.predecessors)
            for key, predecessors in self.predecessors.items()
        }
        current_level = sorted(key for key, degree in in_degree.items() if degree == 0)
        levels: list[list[Operation]] = []

        processed = 0
        while current_level:
            levels.append([self.operation_map[key] for key in current_level])

            next_level: list[str] = []
            for operation_id in current_level:
                processed += 1
                for dependent_id, predecessors in self.predecessors.items():
                    if operation_id in predecessors:
                        in_degree[dependent_id] -= 1
                        if in_degree[dependent_id] == 0:
                            next_level.append(dependent_id)

            current_level = sorted(next_level)

        if processed != len(self.predecessors):
            raise CircularDependencyError("Circular dependency detected in DAG")

        return levels

    def get_predecessors(self, operation_id: str) -> list[str]:
        """Return upstream dependency ids for the given operation.

        Args:
            operation_id: Id of the operation to look up.

        Raises:
            AssetNotFoundError: If the operation id is not in the DAG.
        """
        if operation_id not in self.operation_map:
            raise AssetNotFoundError(f"Operation '{operation_id}' not found in DAG")
        return self.predecessors.get(operation_id, [])

    def get_successors(self, operation_id: str) -> list[str]:
        """Return downstream dependent ids for the given operation.

        Args:
            operation_id: Id of the operation to look up.

        Raises:
            AssetNotFoundError: If the operation id is not in the DAG.
        """
        if operation_id not in self.operation_map:
            raise AssetNotFoundError(f"Operation '{operation_id}' not found in DAG")
        return self.successors.get(operation_id, [])

    # -- Materialization -------------------------------------------------------

    def materialize(
        self,
        window: Partition | PartitionWindow | None = None,
    ) -> RunResult:
        """Execute all operations in dependency order using a default ``AsyncRunner``.

        Sync entrypoint for scripts, REPLs, and notebooks; drives
        `materialize_async` to completion on the bridge loop
        (see `interloper.run`):

        ```py
        result = dag.materialize(partition)
        ```

        Async code awaits `materialize_async` instead.

        Args:
            window: The window every operation in the DAG is run for; a partition is
                accepted as the window of one. ``None`` for an unpartitioned DAG.

        Returns:
            The result of the DAG execution.
        """
        from interloper.utils import concurrency

        return concurrency.run(self.materialize_async(window))

    async def materialize_async(
        self,
        window: Partition | PartitionWindow | None = None,
    ) -> RunResult:
        """Execute all operations in dependency order using a default ``AsyncRunner``.

        Args:
            window: The window every operation in the DAG is run for; a partition is
                accepted as the window of one. ``None`` for an unpartitioned DAG.

        Returns:
            The result of the DAG execution.
        """
        from interloper.runner.async_runner import AsyncRunner

        span_attributes: dict[str, Any] = {attributes.DAG_OPERATION_COUNT: len(self.operations)}
        if window is not None:
            span_attributes[attributes.PARTITION] = str(window)
        with tracer().start_as_current_span("interloper.dag.materialize", attributes=span_attributes) as span:
            result = await AsyncRunner().run(dag=self, window=window)
            # A failed run is returned, not raised; without this the trace's
            # root span reads OK while the failure sits on a descendant.
            if result.status is ExecutionStatus.FAILED:
                span.set_status(StatusCode.ERROR, f"{len(result.failed_ids)} operation(s) failed")
            return result

    # -- Serialization ---------------------------------------------------------

    def to_spec(self) -> DAGSpec:
        """Serialize this DAG to a reconstructible spec.

        One item per root of the graph: a standalone asset is an item of its
        own, and a source-owned asset travels inside its owning source's item,
        which is what also gives the parent of an upstream this run only reads
        an item of its own, carrying that one asset and nothing else of the
        source.

        Every item shares one closed `SerializationContext` over the
        DAG's own nodes: a destination bound to several roots is written once
        and referenced everywhere else, a source writes the graph's copies of
        its assets (flagged read-only in a mini-DAG, or only some of them in a
        partial run) rather than its originals, and a binding pointing at an
        owned component outside this graph is left out rather than written
        as a reference nothing answers. The owners are known before anything
        is written, so a component's upstream sources refer to those that are
        items and only name the others (see `Source.to_spec`).

        Returns:
            A DAGSpec that can reconstruct an equivalent DAG.
        """
        owners = {operation.parent.id: operation.parent for operation in self.operations if operation.parent}
        context = SerializationContext([*cast("list[Component]", self.operations), *owners.values()])
        items: list[Spec] = []
        written_owners: set[str] = set()
        for operation in self.operations:
            owner = operation.parent
            if owner is None:
                items.append(operation.to_spec(context=context))
            elif owner.id not in written_owners:
                written_owners.add(owner.id)
                items.append(owner.to_spec(context=context))
        return DAGSpec(items=items)

    @classmethod
    def from_spec(
        cls,
        spec: DAGSpec,
        catalog: Catalog | None = None,
        *,
        collection: Collection | None = None,
    ) -> DAG:
        """Reconstruct a DAG from a spec.

        Args:
            spec: A DAGSpec produced by `to_spec`.
            catalog: Catalog used to resolve ``key`` references, shared
                across the spec's items. Defaults to the settings-configured
                catalog, built lazily.
            collection: The components that exist beyond the document; a
                reference the document does not carry resolves through its
                ``get``, and the DAG built matches its automatic relations
                against it after its own nodes. ``None`` makes such a
                reference an error and matches the nodes only.

        Returns:
            A new DAG with the same structure.
        """
        return spec.reconstruct(catalog, collection=collection)

    @classmethod
    def from_spec_file(
        cls,
        path: str | Path,
        catalog: Catalog | None = None,
        *,
        collection: Collection | None = None,
    ) -> DAG:
        """Compile a runnable component spec file into a DAG.

        Loads every `Spec` document the
        file holds (with ``${VAR}`` env interpolation), reconstructs them
        against one shared registry so a reference may cross documents, and
        compiles the DAG over all of them: the file-based counterpart of
        targeting a runnable component by id, and what
        `to_spec` writes back.

        Args:
            path: Path to the YAML spec document(s).
            catalog: Catalog used to resolve ``key`` references. Defaults to
                the settings-configured catalog, built lazily.
            collection: The components that exist beyond the document; a
                reference the document does not carry resolves through its
                ``get``, and the DAG built matches its automatic relations
                against it after its own nodes. ``None`` makes such a
                reference an error and matches the nodes only.

        Invalid documents surface as ``SpecError`` from the spec loader.

        Returns:
            The DAG over every root the file declares.

        Raises:
            DAGError: If a root's kind declares no workload.
        """
        context = SerializationContext(collection=collection)
        roots = [spec.reconstruct(catalog, context=context) for spec in Spec.all_from_file(path)]
        context.bind()
        for root in roots:
            if not isinstance(root, Workload):
                raise DAGError(f"'{getattr(root, 'kind', type(root).__name__)}' components are not runnable")
        return cls(*cast("list[Workload]", roots), collection=collection)

    @classmethod
    def from_paths(cls, paths: list[str]) -> DAG:
        """Build a DAG from dotted import paths, each a Source or Asset class or a configured instance of one.

        Args:
            paths: Dotted (or composite ``module:Class``) import paths: a class
                (``weather.OpenMeteo``) runs one default instance of it, an
                instance (``weather.paris``) runs as configured.

        Returns:
            The DAG over the named workloads.

        Raises:
            DAGError: If a path fails to import, or names neither a Source or
                Asset class nor an instance of one.
        """
        workloads: list[Workload | type[Workload]] = []
        for path in paths:
            try:
                imported = import_from_path(path)
            except (ImportError, AttributeError) as error:
                raise DAGError(f"failed to import '{path}': {error}") from error
            if not (isinstance(imported, Workload) or (isinstance(imported, type) and issubclass(imported, Workload))):
                raise DAGError(f"'{path}' is neither a Source or Asset class nor an instance of one")
            workloads.append(imported)
        return cls(*workloads)

    def check_window(self, window: PartitionWindow | None) -> None:
        """Check the window against every enabled partitioned operation before anything executes.

        A run whose window no operation can serve fails as a whole, listing
        every failing operation, instead of failing the offending operations
        while the rest of the DAG executes.

        Args:
            window: The run's window, ``None`` for an unscoped run.

        Raises:
            PartitionError: If the window is not valid for at least one enabled
                partitioned operation, naming each one with its own predicate.
        """
        problems: list[str] = []
        for operation in self.operations:
            if not operation.enabled or operation.partitioning is None:
                continue
            try:
                operation.partitioning.check(window)
            except PartitionError as error:
                problems.append(f"'{operation.key}' {error}")
        if problems:
            raise PartitionError("The run's window is not valid for every operation: " + "; ".join(problems))

    # -- Subgraph --------------------------------------------------------------

    def mini_dag(self, operation_id: str) -> DAG:
        """Create a mini-DAG with the target operation and its immediate parents.

        A DAG over the target alone: its bound upstreams join as
        disabled copies through the very mechanism any run uses for
        an upstream it does not materialize
        (`_include_read_only_upstreams`), so the parents are there,
        under their own ids, read instead of executed.

        Args:
            operation_id: Id of the operation the mini-DAG is built around.

        Returns:
            A new DAG containing only the target operation and its parents.

        Raises:
            AssetNotFoundError: If the operation id is not in the DAG.
        """
        if operation_id not in self.operation_map:
            raise AssetNotFoundError(f"Operation '{operation_id}' not found in DAG")

        target = self.operation_map[operation_id]
        # Only an asset has upstreams to pull in, and only an asset can be re-flagged.
        return DAG(target(enabled=True) if isinstance(target, Asset) else target)
