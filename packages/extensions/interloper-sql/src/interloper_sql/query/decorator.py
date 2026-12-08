"""The ibis_view decorator: an asset computed by an Ibis expression and stored as a view."""

from __future__ import annotations

from interloper.asset import Asset, View
from interloper.asset.decorator import AssetDecorator

from interloper_sql.query.base import Ibis

ibis_view = AssetDecorator(Asset, compute=Ibis(), storage=View())
