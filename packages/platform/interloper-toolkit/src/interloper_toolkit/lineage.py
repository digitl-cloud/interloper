"""Lineage tools — dependency analysis, impact assessment, and DAG traversal."""

from __future__ import annotations

from collections import defaultdict
from uuid import UUID

from interloper_db import NotFoundError, RelationQuery
from interloper_db.store import Collection
from interloper_db.store.components import ComponentOutline

from interloper_toolkit.context import ToolkitContext
from interloper_toolkit.models import (
    AssetRef,
    CrossSourceDependencies,
    CrossSourceEdge,
    DownstreamResult,
    ImpactAnalysis,
    LineageItem,
    LineageResult,
    RelationEdge,
    ToolError,
    UpstreamResult,
)

_ASSET_EDGES = RelationQuery(from_kind="asset", to_kind="asset", limit=None)


def get_upstream(ctx: ToolkitContext, asset_id: str) -> UpstreamResult | ToolError:
    """Get the direct upstream dependencies of an asset.

    Args:
        asset_id: UUID of the asset to inspect.

    Returns the list of upstream assets that this asset depends on,
    including the relation name used for each dependency.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        assets = _assets(collection)
        target = _require_asset(assets, asset_id)

        upstream = []
        for dep in collection.edges(_ASSET_EDGES).items:
            if dep.from_id == target:
                asset = assets[dep.to_id]
                upstream.append(
                    RelationEdge(
                        asset_id=str(dep.to_id),
                        relation=dep.relation,
                        asset_key=asset.key,
                        source_id=str(asset.parent_id),
                    )
                )

        return UpstreamResult(asset_id=asset_id, upstream=upstream)
    except Exception as e:
        return ToolError(error=str(e))


def get_downstream(ctx: ToolkitContext, asset_id: str) -> DownstreamResult | ToolError:
    """Get the direct downstream dependents of an asset.

    Args:
        asset_id: UUID of the asset to inspect.

    Returns the list of assets that directly depend on this asset.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        assets = _assets(collection)
        target = _require_asset(assets, asset_id)

        downstream = []
        for dep in collection.edges(_ASSET_EDGES).items:
            if dep.to_id == target:
                asset = assets[dep.from_id]
                downstream.append(
                    RelationEdge(
                        asset_id=str(dep.from_id),
                        relation=dep.relation,
                        asset_key=asset.key,
                        source_id=str(asset.parent_id),
                    )
                )

        return DownstreamResult(asset_id=asset_id, downstream=downstream)
    except Exception as e:
        return ToolError(error=str(e))


def get_full_lineage(ctx: ToolkitContext, asset_id: str, direction: str = "upstream") -> LineageResult | ToolError:
    """Recursively traverse the full lineage of an asset.

    Args:
        asset_id: UUID of the asset to start from.
        direction: Either 'upstream' (ancestors) or 'downstream' (dependents).

    Returns an ordered list of assets in the lineage chain with depth levels.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        assets = _assets(collection)
        target = _require_asset(assets, asset_id)
        adj, asset_info = _build_adjacency(collection, assets, direction)

        visited: set[UUID] = set()
        result: list[LineageItem] = []
        queue: list[tuple[UUID, int]] = [(target, 0)]

        while queue:
            current, depth = queue.pop(0)
            if current in visited:
                continue
            visited.add(current)
            if current != target:
                info = asset_info.get(current, {})
                result.append(LineageItem(asset_id=str(current), depth=depth, **info))
            queue.extend((neighbor, depth + 1) for neighbor in adj.get(current, []) if neighbor not in visited)

        return LineageResult(
            asset_id=asset_id,
            direction=direction,
            lineage_count=len(result),
            lineage=result,
        )
    except Exception as e:
        return ToolError(error=str(e))


def impact_analysis(ctx: ToolkitContext, asset_id: str) -> ImpactAnalysis | ToolError:
    """Analyze the downstream impact if an asset fails or is disabled.

    Args:
        asset_id: UUID of the asset to analyze.

    Returns all downstream assets grouped by source, with total affected count.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        assets = _assets(collection)
        target = _require_asset(assets, asset_id)
        adj, asset_info = _build_adjacency(collection, assets, "downstream")

        visited: set[UUID] = set()
        affected: list[LineageItem] = []
        queue: list[tuple[UUID, int]] = [(target, 0)]

        while queue:
            current, depth = queue.pop(0)
            if current in visited:
                continue
            visited.add(current)
            if current != target:
                info = asset_info.get(current, {})
                affected.append(LineageItem(asset_id=str(current), depth=depth, **info))
            queue.extend((neighbor, depth + 1) for neighbor in adj.get(current, []) if neighbor not in visited)

        # Group by source
        by_source: dict[str, list[LineageItem]] = defaultdict(list)
        for item in affected:
            by_source[item.source_key or "unknown"].append(item)

        return ImpactAnalysis(
            asset_id=asset_id,
            total_affected=len(affected),
            by_source=dict(by_source),
        )
    except Exception as e:
        return ToolError(error=str(e))


def cross_source_dependencies(ctx: ToolkitContext) -> CrossSourceDependencies | ToolError:
    """List all dependency edges that cross source boundaries.

    Returns edges where the upstream and downstream assets belong to
    different sources.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        asset_source: dict[UUID, UUID | None] = {}
        asset_info: dict[UUID, AssetRef] = {}
        for asset_id, asset in _assets(collection).items():
            asset_source[asset_id] = asset.parent_id
            asset_info[asset_id] = AssetRef(
                asset_key=asset.key, source_id=str(asset.parent_id) if asset.parent_id else ""
            )

        cross_deps = []
        for dep in collection.edges(_ASSET_EDGES).items:
            src_down = asset_source.get(dep.from_id)
            src_up = asset_source.get(dep.to_id)
            if src_down and src_up and src_down != src_up:
                cross_deps.append(
                    CrossSourceEdge(
                        downstream_asset_id=str(dep.from_id),
                        downstream=asset_info.get(dep.from_id, AssetRef()),
                        upstream_asset_id=str(dep.to_id),
                        upstream=asset_info.get(dep.to_id, AssetRef()),
                        relation=dep.relation,
                    )
                )

        return CrossSourceDependencies(cross_source_count=len(cross_deps), dependencies=cross_deps)
    except Exception as e:
        return ToolError(error=str(e))


# -- Helpers -------------------------------------------------------------------


def _assets(collection: Collection) -> dict[UUID, ComponentOutline]:
    """The organisation's assets by id, from the collection's one read.

    Args:
        collection: The collection the tool call reads through.

    Returns:
        Each asset's outline, keyed by its id.
    """
    return {outline.id: outline for outline in collection.outlines() if outline.kind == "asset"}


def _require_asset(assets: dict[UUID, ComponentOutline], asset_id: str) -> UUID:
    """Resolve an asset id the caller passed to an asset of the organisation.

    Args:
        assets: The organisation's assets by id.
        asset_id: The id as the tool received it.

    Returns:
        The asset's id.

    Raises:
        NotFoundError: If the id names no asset of the organisation.
    """
    target = UUID(asset_id)
    if target not in assets:
        raise NotFoundError(f"Asset {target} not found")
    return target


def _build_adjacency(
    collection: Collection,
    assets: dict[UUID, ComponentOutline],
    direction: str,
) -> tuple[dict[UUID, list[UUID]], dict[UUID, dict[str, str]]]:
    """Build an adjacency map and asset info lookup from all asset-to-asset relations.

    Args:
        collection: The collection the tool call reads through.
        assets: The organisation's assets by id.
        direction: 'upstream' builds child→parents; 'downstream' builds parent→children.

    Returns:
        ``(adjacency_map, asset_info_map)`` — info values feed
        :class:`LineageItem` kwargs (asset_key, source_id, source_key).
    """
    asset_info = {
        asset_id: {
            "asset_key": asset.key,
            "source_id": str(asset.parent_id) if asset.parent_id else "",
            "source_key": (asset.source_key or "unknown") if asset.parent_id else "",
        }
        for asset_id, asset in assets.items()
    }

    adj: dict[UUID, list[UUID]] = defaultdict(list)
    for dep in collection.edges(_ASSET_EDGES).items:
        if direction == "upstream":
            adj[dep.from_id].append(dep.to_id)
        else:
            adj[dep.to_id].append(dep.from_id)

    return adj, asset_info
