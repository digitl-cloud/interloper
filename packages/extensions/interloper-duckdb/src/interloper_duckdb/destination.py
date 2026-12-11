"""DuckDB destination: tables in a DuckDB file or a MotherDuck database."""

from __future__ import annotations

import datetime
import threading
import warnings
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar

import duckdb
import pandas as pd
from interloper.destination import DatabaseDestination, Destination, IOContext, destination
from interloper.errors import DataNotFoundError, SchemaError
from interloper.partitioning import PartitionFilter
from interloper.representation import TableData
from interloper.resource import InputField
from interloper.schema import FieldSpec
from pydantic import PrivateAttr

from interloper_duckdb.connection import DuckDBConnection
from interloper_duckdb.types import column_type, quote, read_value, rounds

if TYPE_CHECKING:
    import pyarrow as pa

DEFAULT_SCHEMA = "main"

_BATCH = "interloper_batch"

# DuckDB reports two overlapping creates of one schema or table as a
# write-write conflict even with IF NOT EXISTS, and table creation is rare.
_DDL_LOCK = threading.Lock()


@dataclass
class _Transaction:
    """One write's transaction: the cursor it runs on, and whether it has begun.

    Attributes:
        cursor: The cursor every statement of the write runs on.
        begun: Whether ``BEGIN TRANSACTION`` has been issued on it.
    """

    cursor: duckdb.DuckDBPyConnection
    begun: bool = False


@destination(
    key="duckdb_destination",
    name="DuckDB",
    icon="icon:duckdb",
    tags=["Database"],
    maturity="alpha",
)
class DuckDBDestination(DatabaseDestination):
    """DuckDB destination.

    A dataset is a DuckDB schema: the asset's dataset, else ``default_dataset``,
    else ``main``. Tables are created on first write with typed columns and
    are never altered afterwards, but for a query's table, which gains the
    columns its declared schema gains.
    """

    dialect: ClassVar[str | None] = "duckdb"

    connection: DuckDBConnection

    default_dataset: str | None = InputField(default=None, description="Default schema for assets without a dataset")

    _transactions: dict[int, _Transaction] = PrivateAttr(default_factory=dict)

    # -- Helpers ---------------------------------------------------------------

    def _schema(self, dataset: str | None) -> str:
        """Return the schema a dataset resolves to.

        Args:
            dataset: The asset's dataset, or ``None`` to fall back to the destination's default.

        Returns:
            The schema name.
        """
        return dataset or self.default_dataset or DEFAULT_SCHEMA

    @contextmanager
    def _cursor(self) -> Generator[duckdb.DuckDBPyConnection, None, None]:
        """Yield the cursor an operation runs on.

        Inside :meth:`transaction` that is the thread's transaction cursor, so
        the delete and the insert commit together; otherwise a fresh cursor,
        closed after use.

        Yields:
            The cursor.
        """
        held = self._transactions.get(threading.get_ident())
        if held is not None:
            yield held.cursor
            return
        cursor = self.connection.client.cursor()
        try:
            yield cursor
        finally:
            cursor.close()

    def _begin(self) -> None:
        """Begin the calling thread's transaction, if it holds one that has not begun.

        Called right before the first data change rather than on entering
        :meth:`transaction`: a DuckDB transaction reads the catalog as of its
        first statement, so a table created before it begins is visible to it.
        """
        held = self._transactions.get(threading.get_ident())
        if held is not None and not held.begun:
            held.cursor.execute("BEGIN TRANSACTION")
            held.begun = True

    def _columns(self, cursor: duckdb.DuckDBPyConnection, table: str, dataset: str | None) -> dict[str, str]:
        """Read a table's columns and their types.

        Args:
            cursor: The cursor to query through.
            table: Table name.
            dataset: The schema, or ``None`` for the destination's default.

        Returns:
            Column name to DuckDB type in table order, empty when the table does not exist.
        """
        rows = cursor.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            [self._schema(dataset), table],
        ).fetchall()
        return dict(rows)

    def _stored_columns(self, cursor: duckdb.DuckDBPyConnection, table: str, dataset: str | None) -> dict[str, str]:
        """Read the columns of a table that must exist, as a read does.

        Args:
            cursor: The cursor to query through.
            table: Table name.
            dataset: The schema, or ``None`` for the destination's default.

        Returns:
            Column name to DuckDB type in table order.

        Raises:
            DataNotFoundError: If the table does not exist yet.
        """
        types = self._columns(cursor, table, dataset)
        if not types:
            raise DataNotFoundError(
                f"Table '{self._schema(dataset)}.{table}' does not exist. Has the asset been materialized?"
            )
        return types

    def _table_type(self, cursor: duckdb.DuckDBPyConnection, table: str, dataset: str | None) -> str | None:
        """Read whether a name holds a table or a view.

        Args:
            cursor: The cursor to query through.
            table: Table name.
            dataset: The schema, or ``None`` for the destination's default.

        Returns:
            ``"BASE TABLE"`` or ``"VIEW"``, ``None`` when nothing holds the name.
        """
        row = cursor.execute(
            "SELECT table_type FROM information_schema.tables "
            "WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ?",
            [self._schema(dataset), table],
        ).fetchone()
        return row[0] if row is not None else None

    def _select(
        self, table: str, dataset: str | None, where: PartitionFilter | None, limit: int | None = None
    ) -> pd.DataFrame:
        """Select the rows a filter selects, or every row, at most *limit* of them, as a DataFrame.

        Args:
            table: Target table name.
            dataset: The schema, or ``None`` for the destination's default.
            where: The rows to select; ``None`` for the whole table.
            limit: The most rows to select; ``None`` for every one.

        Returns:
            The selected rows.

        """
        with self._cursor() as cursor:
            types = self._stored_columns(cursor, table, dataset)
            query = f"SELECT * FROM {self.qualified_name(table, dataset)}"
            parameters: list[Any] = []
            if where is not None:
                predicate, parameters = self._predicate(where, types)
                query += f" WHERE {predicate}"
            if limit is not None:
                query += " LIMIT ?"
                parameters = [*parameters, limit]
            return cursor.execute(query, parameters).df()

    def _create_table(
        self, cursor: duckdb.DuckDBPyConnection, table: str, dataset: str | None, specs: list[FieldSpec]
    ) -> None:
        """Create the schema and the table, unless they already exist.

        Runs before the write's transaction begins, each statement committing
        on its own, and one creation at a time in the process, so concurrent
        assets writing to a new schema (or partitions to a new table) never
        race on it.

        Args:
            cursor: The cursor to run the statements on, outside a transaction.
            table: Table name.
            dataset: The schema, or ``None`` for the destination's default.
            specs: The table's field specs.
        """
        columns = ", ".join(
            f"{quote(spec.name)} {column_type(spec)}{'' if spec.nullable else ' NOT NULL'}" for spec in specs
        )
        statements = (
            f"CREATE SCHEMA IF NOT EXISTS {quote(self._schema(dataset))}",
            f"CREATE TABLE IF NOT EXISTS {self.qualified_name(table, dataset)} ({columns})",
        )
        with _DDL_LOCK:
            for statement in statements:
                cursor.execute(statement)

    def _predicate(self, where: PartitionFilter, types: dict[str, str]) -> tuple[str, list[Any]]:
        """Render a partition filter as a parameterised predicate.

        Each parameter is cast to the column's type, so a partition key that
        arrives as a string compares against a ``DATE`` or ``BIGINT`` column.
        Against a ``VARCHAR`` column, date and datetime bounds are rendered in
        ISO 8601 (``T`` separator), the form the rows carry, since DuckDB's
        own cast to text separates with a space and would compare out of order.

        Args:
            where: The filter to render.
            types: The table's column types.

        Returns:
            The predicate text and its parameters.
        """
        column = quote(where.column)
        column_type = types.get(where.column)
        placeholder = f"CAST(? AS {column_type})" if column_type is not None else "?"
        if where.values is not None:
            placeholders = ", ".join(placeholder for _ in where.values)
            return f"{column} IN ({placeholders})", list(where.values)
        assert where.bounds is not None
        start, end = where.bounds
        if column_type == "VARCHAR":
            start, end = (_iso(bound) for bound in (start, end))
        return f"{column} >= {placeholder} AND {column} < {placeholder}", [start, end]

    # -- DatabaseDestination hooks ---------------------------------------------

    def insert(self, table: str, dataset: str | None, data: Any, context: IOContext) -> None:
        """Insert data through a registered DataFrame, creating the table on first write.

        A missing table is created from the effective schema (declared on the
        asset, or inferred during conform), else from a schema inferred from
        the data here, so the table is always typed. Columns the table does
        not have are dropped with a warning, and the rest are inserted by name.

        Args:
            table: Target table name.
            dataset: The schema, or ``None`` for the destination's default.
            data: The data in its native representation.
            context: IO context carrying the asset and effective schema.

        Raises:
            RuntimeError: If the table is still missing after creating it.
        """
        with self._cursor() as cursor:
            columns = self._columns(cursor, table, dataset)
            if not columns:
                schema = context.schema or TableData.from_data(data).infer()
                self._create_table(cursor, table, dataset, schema.field_specs())
                columns = self._columns(cursor, table, dataset)
            if not columns:
                raise RuntimeError(f"Table '{self._schema(dataset)}.{table}' could not be created.")

            ref = self.qualified_name(table, dataset)
            frame = TableData.from_data(data).to("dataframe")
            extras = [str(c) for c in frame.columns if str(c) not in columns]
            if extras:
                warnings.warn(
                    f"Columns {extras} are not in the schema for '{self._schema(dataset)}.{table}' "
                    "and will not be written.",
                    UserWarning,
                    stacklevel=2,
                )
            present = ", ".join(quote(c) for c in columns if c in frame.columns)
            if not present:
                return
            self._begin()
            cursor.register(_BATCH, frame)
            # Not in a finally: after a failed INSERT DuckDB refuses every statement until ROLLBACK, which would
            # mask the real error. The rollback, or closing the cursor, drops the registration instead.
            cursor.execute(f"INSERT INTO {ref} ({present}) SELECT {present} FROM {_BATCH}")
            cursor.unregister(_BATCH)

    def delete(self, table: str, dataset: str | None, where: PartitionFilter | None) -> None:
        """Delete the rows a filter selects, or every row.

        A table that does not exist has nothing to delete, nor has a view,
        which a query's write replaces with a table.

        Args:
            table: Target table name.
            dataset: The schema, or ``None`` for the destination's default.
            where: The rows to delete; ``None`` for the whole table.
        """
        with self._cursor() as cursor:
            if self._table_type(cursor, table, dataset) != "BASE TABLE":
                return
            types = self._columns(cursor, table, dataset)
            self._begin()
            ref = self.qualified_name(table, dataset)
            if where is None:
                cursor.execute(f"DELETE FROM {ref}")
                return
            predicate, parameters = self._predicate(where, types)
            cursor.execute(f"DELETE FROM {ref} WHERE {predicate}", parameters)

    def insert_query(self, table: str, dataset: str | None, sql: str, context: IOContext) -> None:
        """Insert a query's result into the table, created from the declared schema.

        A view of the same name is dropped and the table created before the
        write's transaction begins, as `insert` creates a missing table; an
        existing table gains the declared columns it lacks. The columns are
        named from the schema, so the query's are matched by name, never by
        position.

        Args:
            table: Target table name.
            dataset: The schema, or ``None`` for the destination's default.
            sql: The query, in DuckDB's dialect.
            context: IO context carrying the asset and its declared schema.
        """
        assert context.schema is not None
        specs = context.schema.field_specs()
        ref = self.qualified_name(table, dataset)
        with self._cursor() as cursor:
            table_type = self._table_type(cursor, table, dataset)
            if table_type == "VIEW":
                with _DDL_LOCK:
                    cursor.execute(f"DROP VIEW {ref}")
            if table_type != "BASE TABLE":
                self._create_table(cursor, table, dataset, specs)
            else:
                present = self._columns(cursor, table, dataset)
                with _DDL_LOCK:
                    for spec in specs:
                        if spec.name not in present:
                            cursor.execute(f"ALTER TABLE {ref} ADD COLUMN {quote(spec.name)} {column_type(spec)}")
            columns = ", ".join(quote(spec.name) for spec in specs)
            self._begin()
            cursor.execute(f"INSERT INTO {ref} ({columns}) SELECT {columns} FROM ({sql})")

    def select(self, table: str, dataset: str | None, where: PartitionFilter | None) -> pd.DataFrame:
        """Select the rows a filter selects, or every row, as a DataFrame.

        Args:
            table: Target table name.
            dataset: The schema, or ``None`` for the destination's default.
            where: The rows to select; ``None`` for the whole table.

        Returns:
            The selected rows.
        """
        return self._select(table, dataset, where)

    def head(self, context: IOContext, limit: int) -> pd.DataFrame:
        """Select at most *limit* rows of what the context covers, from a table or a view, the limit in the query.

        Args:
            context: IO context carrying the target asset, the window and the effective schema.
            limit: The most rows to return.

        Returns:
            The rows, as a DataFrame.
        """
        table, dataset = self._target(context)
        return self._select(table, dataset, self._where(context), limit)

    def scan(self, context: IOContext, columns: list[str] | None, limit: int | None) -> Iterator[pa.RecordBatch]:
        """Stream what the context covers in a table or a view, only the columns, window and rows asked for.

        Each declared column is read as its field's values (see `read_value`),
        so a nested or repeated field stored as JSON comes back as a struct or a
        list. The rows are read on a cursor of their own, outside any write
        transaction, so a plan may pull them on any thread.

        Args:
            context: IO context carrying the target asset, the window and the effective schema.
            columns: The columns to read; ``None`` for the declared ones, or every
                stored one when the context carries no schema.
            limit: The most rows to read; ``None`` for all.

        Yields:
            The rows, one Arrow record batch at a time.

        Raises:
            SchemaError: If a column to read is not in the table, or holds
                fractions its declared field would round (see `rounds`).
        """
        table, dataset = self._target(context)
        where = self._where(context)
        declared = {spec.name: spec for spec in context.schema.field_specs()} if context.schema is not None else {}
        cursor = self.connection.client.cursor()
        try:
            stored = self._stored_columns(cursor, table, dataset)
            wanted = columns if columns is not None else list(declared) or list(stored)
            missing = [column for column in wanted if column not in stored]
            if missing:
                names = ", ".join(repr(name) for name in missing)
                raise SchemaError(f"Table '{self._schema(dataset)}.{table}' has no column {names}.")
            rounded = [column for column in wanted if column in declared and rounds(declared[column], stored[column])]
            if rounded:
                names = ", ".join(f"{name!r} ({stored[name]})" for name in rounded)
                raise SchemaError(
                    f"Table '{self._schema(dataset)}.{table}' stores {names} "
                    "as a fractional type an int field would round."
                )
            selected = ", ".join(self._scanned(column, stored[column], declared.get(column)) for column in wanted)
            query = f"SELECT {selected} FROM {self.qualified_name(table, dataset)}"
            parameters: list[Any] = []
            if where is not None:
                predicate, parameters = self._predicate(where, stored)
                query += f" WHERE {predicate}"
            if limit is not None:
                query += " LIMIT ?"
                parameters.append(limit)
            yield from cursor.sql(query, params=parameters).to_arrow_reader()
        finally:
            cursor.close()

    @staticmethod
    def _scanned(column: str, stored: str, spec: FieldSpec | None) -> str:
        """Render one column of a scan's select list, read as its declared field's values when declared.

        Args:
            column: The column's name.
            stored: The column's stored type.
            spec: The column's declared field, ``None`` when the context does not declare it.

        Returns:
            The quoted column, or the expression reading it aliased back to its name.
        """
        name = quote(column)
        return name if spec is None else f"{read_value(spec, name, stored)} AS {name}"

    def has_table(self, table: str, dataset: str | None) -> bool:
        """Whether the table exists, read from the information schema.

        Args:
            table: Target table name.
            dataset: The schema, or ``None`` for the destination's default.

        Returns:
            True when the table exists.
        """
        with self._cursor() as cursor:
            return bool(self._columns(cursor, table, dataset))

    def count(self, table: str, dataset: str | None, column: str) -> dict[str, int]:
        """Return row counts grouped by a column.

        Args:
            table: Target table name.
            dataset: The schema, or ``None`` for the destination's default.
            column: Column to group by.

        Returns:
            Mapping from the column's value (as a string) to its row count.

        Raises:
            DataNotFoundError: If the table does not exist.
        """
        with self._cursor() as cursor:
            if not self._columns(cursor, table, dataset):
                raise DataNotFoundError(
                    f"Table '{self._schema(dataset)}.{table}' does not exist. Has the asset been materialized?"
                )
            rows = cursor.execute(
                f"SELECT CAST({quote(column)} AS VARCHAR) AS partition_value, COUNT(*) AS cnt "
                f"FROM {self.qualified_name(table, dataset)} GROUP BY 1"
            ).fetchall()
        return dict(rows)

    @contextmanager
    def transaction(self) -> Generator[None, None, None]:
        """Run one write, a delete followed by an insert, as one DuckDB transaction.

        The transaction lives on one cursor held for the calling thread, which
        the hooks pick up through :meth:`_cursor`; the engine runs a whole
        write on one thread, and concurrent writes each hold their own. It
        begins at the first data change (see :meth:`_begin`), so creating a
        missing table is not part of it and survives a rollback.

        Yields:
            ``None``; the write runs inside the block, committed on success
            and rolled back on any exception.
        """
        ident = threading.get_ident()
        held = _Transaction(self.connection.client.cursor())
        self._transactions[ident] = held
        try:
            yield
        except BaseException:
            if held.begun:
                held.cursor.execute("ROLLBACK")
            raise
        else:
            if held.begun:
                held.cursor.execute("COMMIT")
        finally:
            del self._transactions[ident]
            held.cursor.close()

    # -- Views -----------------------------------------------------------------

    def table_parts(self, table: str, dataset: str | None) -> tuple[str, str]:
        """The schema and table a reference names.

        Args:
            table: Table name.
            dataset: The schema, or ``None`` for the destination's default.

        Returns:
            ``(schema, table)``.
        """
        return (self._schema(dataset), table)

    def replace_view(self, table: str, dataset: str | None, sql: str) -> None:
        """Create or replace a view, creating its schema first.

        Args:
            table: The view's name.
            dataset: The schema, or ``None`` for the destination's default.
            sql: The view's query.
        """
        with self._cursor() as cursor, _DDL_LOCK:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {quote(self._schema(dataset))}")
            cursor.execute(f"CREATE OR REPLACE VIEW {self.qualified_name(table, dataset)} AS {sql}")

    def reaches(self, other: Destination) -> bool:
        """Whether *other* is a DuckDB destination on the same database.

        An in-memory database exists only inside its own connection, so it is
        shared only through the same connection instance; a database file or
        MotherDuck database is shared by its path.

        Args:
            other: The destination holding an upstream's table.

        Returns:
            True when both destinations use one connection, or share a non-memory database path.
        """
        if not isinstance(other, DuckDBDestination):
            return False
        if other.connection is self.connection:
            return True
        return self.connection.database != ":memory:" and other.connection.database == self.connection.database


def _iso(value: Any) -> Any:
    """Render a date or datetime as ISO 8601, leaving any other value as is.

    Args:
        value: A partition bound.

    Returns:
        The ISO string for a date or datetime, else *value*.
    """
    return value.isoformat() if isinstance(value, datetime.date) else value
