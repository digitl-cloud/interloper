"""Lineage tools — dependency analysis, impact assessment, and DAG traversal."""

from __future__ import annotations

from collections import defaultdict

from interloper_db import NotFoundError, RelationQuery
from interloper_db.store import Collection, ComponentRef

from interloper_toolkit.context import ToolkitContext
from interloper_toolkit.models import (
    CrossSourceDependencies,
    DownstreamResult,
    ImpactAnalysis,
    LineageItem,
    LineageResult,
    ToolError,
    UpstreamResult,
)

_ASSET_EDGES = RelationQuery(from_kind="asset", to_kind="asset", limit=None)


def get_upstream(ctx: ToolkitContext, asset_id: str) -> UpstreamResult | ToolError:
    """Get the direct upstream dependencies of an asset.

    Args:
        asset_id: UUID of the asset to inspect.

    Returns the upstream assets this asset depends on, grouped by the name of
    the relation each is read through.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        assets = _assets(collection)
        target = _require_asset(collection, asset_id)

        upstream: dict[str, list[ComponentRef]] = defaultdict(list)
        for edge in collection.edges(_ASSET_EDGES).items:
            if edge.from_id == target:
                upstream[edge.relation].append(assets[edge.to_id])

        return UpstreamResult(asset_id=asset_id, upstream=dict(upstream))
    except Exception as e:
        return ToolError(error=str(e))


def get_downstream(ctx: ToolkitContext, asset_id: str) -> DownstreamResult | ToolError:
    """Get the direct downstream dependents of an asset.

    Args:
        asset_id: UUID of the asset to inspect.

    Returns the assets that directly depend on this asset, grouped by the name
    of the relation each reads it through.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        assets = _assets(collection)
        target = _require_asset(collection, asset_id)

        downstream: dict[str, list[ComponentRef]] = defaultdict(list)
        for edge in collection.edges(_ASSET_EDGES).items:
            if edge.to_id == target:
                downstream[edge.relation].append(assets[edge.from_id])

        return DownstreamResult(asset_id=asset_id, downstream=dict(downstream))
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
        target = _require_asset(collection, asset_id)
        adjacency = _build_adjacency(collection, direction)

        visited: set[str] = set()
        result: list[LineageItem] = []
        queue: list[tuple[str, int]] = [(target, 0)]

        while queue:
            current, depth = queue.pop(0)
            if current in visited:
                continue
            visited.add(current)
            if current != target:
                result.append(LineageItem(component=assets[current], depth=depth))
            queue.extend((neighbor, depth + 1) for neighbor in adjacency.get(current, []) if neighbor not in visited)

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
        target = _require_asset(collection, asset_id)
        adjacency = _build_adjacency(collection, "downstream")

        visited: set[str] = set()
        affected: list[LineageItem] = []
        queue: list[tuple[str, int]] = [(target, 0)]

        while queue:
            current, depth = queue.pop(0)
            if current in visited:
                continue
            visited.add(current)
            if current != target:
                affected.append(LineageItem(component=assets[current], depth=depth))
            queue.extend((neighbor, depth + 1) for neighbor in adjacency.get(current, []) if neighbor not in visited)

        # Group by source
        by_source: dict[str, list[LineageItem]] = defaultdict(list)
        for item in affected:
            by_source[item.component.source_key or "unknown"].append(item)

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
    different sources. Each edge goes from the asset that reads (the
    downstream) to the asset it reads (the upstream); ``components`` names
    each asset on those edges once.
    """
    try:
        collection = ctx.store.collection(ctx.org_id)
        assets = _assets(collection)

        crossing = []
        components: dict[str, ComponentRef] = {}
        for edge in collection.edges(_ASSET_EDGES).items:
            reader, read = assets[edge.from_id], assets[edge.to_id]
            if reader.parent_id and read.parent_id and reader.parent_id != read.parent_id:
                crossing.append(edge)
                components.setdefault(reader.id, reader)
                components.setdefault(read.id, read)

        return CrossSourceDependencies(
            cross_source_count=len(crossing), edges=crossing, components=list(components.values())
        )
    except Exception as e:
        return ToolError(error=str(e))


# -- Helpers -------------------------------------------------------------------


def _assets(collection: Collection) -> dict[str, ComponentRef]:
    """The organisation's assets by id, from the collection's one read.

    Args:
        collection: The collection the tool call reads through.

    Returns:
        Each asset's ref, keyed by its id.
    """
    return {ref.id: ref for ref in collection.refs() if ref.kind == "asset"}


def _require_asset(collection: Collection, asset_id: str) -> str:
    """Resolve an asset id the caller passed to an asset of the organisation.

    Called once `_assets` read the organisation, so the lookup costs no statement.

    Args:
        collection: The collection the tool call reads through.
        asset_id: The id as the tool received it, in any spelling of its UUID.

    Returns:
        The asset's id, as the collection keys it.

    Raises:
        NotFoundError: If the id names no asset of the organisation, or is no UUID.
    """
    asset = collection.get(asset_id)
    if asset is None or asset.kind != "asset":
        raise NotFoundError(f"Asset {asset_id} not found")
    return asset.id


def _build_adjacency(collection: Collection, direction: str) -> dict[str, list[str]]:
    """Build an adjacency map from all asset-to-asset relations.

    Args:
        collection: The collection the tool call reads through.
        direction: 'upstream' builds child→parents; 'downstream' builds parent→children.

    Returns:
        Each asset id mapped to the ids of its neighbours in that direction.
    """
    adjacency: dict[str, list[str]] = defaultdict(list)
    for edge in collection.edges(_ASSET_EDGES).items:
        if direction == "upstream":
            adjacency[edge.from_id].append(edge.to_id)
        else:
            adjacency[edge.to_id].append(edge.from_id)

    return adjacency
