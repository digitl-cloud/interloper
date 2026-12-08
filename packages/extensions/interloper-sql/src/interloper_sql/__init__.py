"""Interloper SQL integration: portable Ibis queries, and a SQLAlchemy-backed destination behind the postgres extra."""

from interloper_sql.query import Ibis, ibis_asset, ibis_view, latest, local_date, union

try:
    from interloper_sql.connection import SQLConnection
    from interloper_sql.destination import SQLDestination
except ModuleNotFoundError as error:
    # the destination and its connection need the postgres extra; the queries do not
    if error.name != "sqlalchemy":
        raise
    __all__ = [
        "Ibis",
        "ibis_asset",
        "ibis_view",
        "latest",
        "local_date",
        "union",
    ]
else:
    __all__ = [
        "Ibis",
        "SQLConnection",
        "SQLDestination",
        "ibis_asset",
        "ibis_view",
        "latest",
        "local_date",
        "union",
    ]
