"""The ibis_view and ibis_asset decorators: an asset computed by an Ibis expression, stored as a view or a table."""

from __future__ import annotations

from interloper.asset import Asset, Table, View
from interloper.asset.decorator import AssetDecorator

from interloper_sql.query.base import Ibis

ibis_view = AssetDecorator(Asset, compute=Ibis(), storage=View())
ibis_asset = AssetDecorator(Asset, compute=Ibis(), storage=Table())
