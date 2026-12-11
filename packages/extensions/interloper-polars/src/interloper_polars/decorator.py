"""The polars_asset decorator: an asset computed by a lazy Polars plan, stored as a table."""

from __future__ import annotations

from interloper.asset import Asset, Table
from interloper.asset.decorator import AssetDecorator

from interloper_polars.compute import Polars

polars_asset = AssetDecorator(Asset, compute=Polars(), storage=Table())
