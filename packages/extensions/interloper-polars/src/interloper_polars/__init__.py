"""Interloper Polars integration: the Polars representation and the lazy Polars compute.

Importing the package does not import polars, which only its frames load:
the type mapping, which does, is `interloper_polars.types`.
"""

from interloper_polars.compute import Polars
from interloper_polars.decorator import polars_asset
from interloper_polars.representation import PolarsRepresentation

__all__ = ["Polars", "PolarsRepresentation", "polars_asset"]
