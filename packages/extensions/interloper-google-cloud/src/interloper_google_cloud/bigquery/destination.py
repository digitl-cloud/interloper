"""BigQuery destination implementation."""

from __future__ import annotations

import datetime
import inspect
import json
import warnings
from collections.abc import Sequence
from contextlib import suppress
from functools import cached_property
from typing import Any, ClassVar

import google.auth
import pandas as pd
from google.cloud import bigquery
from google.cloud.exceptions import Conflict, NotFound
from google.oauth2 import service_account
from interloper.destination import DatabaseDestination, Destination, IOContext, destination
from interloper.errors import ConfigError, DataNotFoundError
from interloper.partitioning import (
    Partition,
    PartitionConfig,
    PartitionFilter,
    TimeGranularity,
    TimePartition,
    TimePartitionConfig,
)
from interloper.representation import TableData
from interloper.resource import FetchField, InputField, SelectField
from interloper.utils.data import is_empty
from pydantic import ValidationError

from interloper_google_cloud.bigquery.types import TIME_PARTITIONABLE, column_type, parameter_type, to_fields
from interloper_google_cloud.connection import GoogleCloudConnection

PREVIEW_BYTES_BILLED = 10 * 1024**3


@destination(
    key="bigquery_destination",
    name="BigQuery",
    icon="icon:bigquery",
    tags=["Cloud"],
)
class BigQueryDestination(DatabaseDestination):
    """BigQuery destination.

    Each asset is a table in a dataset of the destination's project: the
    asset's dataset, else the default dataset, created in the destination's
    location when missing. A table is created on first write from the asset's
    schema, time-partitioned on its partition column, and carries the asset's
    descriptions, kept in sync on later writes. A schema the asset declares
    can add columns to its table; an inferred one never does.

    Each write loads its rows in one Parquet load job. Replacing a partition
    deletes its rows first, and BigQuery runs the two jobs apart, so a failed
    load leaves the partition empty until the next write.

    It signs in with the connection's service account key, or with the
    environment's own credentials when the connection has none (workload
    identity in a cluster).
    """

    dialect: ClassVar[str | None] = "bigquery"

    connection: GoogleCloudConnection

    project: str = FetchField(
        provider="connection.projects",
        label_key="name",
        value_key="project_id",
        description="Google Cloud project ID",
        discriminator=True,
    )
    location: str = SelectField(
        description="BigQuery dataset location",
        options=[
            {"label": "EU", "value": "EU"},
            {"label": "US", "value": "US"},
        ],
    )
    default_dataset: str | None = InputField(default=None, description="Default BigQuery dataset")

    @cached_property
    def client(self) -> bigquery.Client:
        """The BigQuery client every write goes through.

        Built from the connection's service-account key when there is one,
        else from ambient credentials (workload identity in-cluster, gcloud's
        application default credentials on a laptop), also when no
        connection is bound and none can be built from the environment.

        Returns:
            The client, cached per destination instance.
        """
        try:
            connection = self.connection
        except ValidationError:
            # no connection bound and none in the environment: the ambient credentials stand in
            connection = None
        if connection and connection.service_account_key:
            key_info = json.loads(connection.service_account_key)
            credentials = service_account.Credentials.from_service_account_info(key_info)
        else:
            credentials, _ = google.auth.default()

        return bigquery.Client(
            project=self.project,
            credentials=credentials,
            location=self.location,
        )

    # -- Helpers ---------------------------------------------------------------

    def _resolve_dataset(self, dataset: str | None) -> str:
        """Return the BigQuery dataset to use.

        Prefers *dataset* (the asset's).  Falls back to
        the destination's ``dataset`` field.

        Args:
            dataset: The asset's dataset, or ``None`` to fall back to the destination's default.

        Returns:
            The resolved dataset name.

        Raises:
            ConfigError: If neither the asset nor the destination names a dataset.
        """
        ds = dataset or self.default_dataset
        if ds is None:
            raise ConfigError(
                "BigQueryDestination requires a dataset. Either set 'dataset' on the asset "
                "or provide 'default_dataset' on the destination."
            )
        return ds

    def _table_ref(self, table: str, dataset: str | None) -> str:
        """Build a fully-qualified BigQuery table reference.

        Args:
            table: Table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.

        Returns:
            ``project.dataset.table`` string, as the API wants it.
        """
        return ".".join(self.table_parts(table, dataset))

    def _get_table(self, table: str, dataset: str | None) -> bigquery.Table | None:
        """Fetch a BigQuery table.

        Args:
            table: Table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.

        Returns:
            The table, or ``None`` if it does not exist.
        """
        try:
            return self.client.get_table(self._table_ref(table, dataset))
        except NotFound:
            return None

    def has_table(self, table: str, dataset: str | None) -> bool:
        """Whether a BigQuery table exists, a wildcard table by any table it covers.

        Args:
            table: Table name; one ending in ``*`` names BigQuery's wildcard
                table over every table starting with what precedes it.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.

        Returns:
            True when the table exists, or for a wildcard name when the
            dataset holds a table it covers.
        """
        if not table.endswith("*"):
            return self._get_table(table, dataset) is not None
        return bool(self._shards(table, dataset))

    def _shards(self, table: str, dataset: str | None) -> list[str]:
        """The tables a wildcard table covers.

        Args:
            table: A table name ending in ``*``, covering every table of the
                dataset starting with what precedes it.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.

        Returns:
            The covered tables' names, none when the dataset does not exist.
        """
        prefix = table.removesuffix("*")
        project, resolved, _ = self.table_parts(table, dataset)
        try:
            return [
                listed.table_id
                for listed in self.client.list_tables(f"{project}.{resolved}")
                if listed.table_id.startswith(prefix)
            ]
        except NotFound:
            return []

    def _create_table(
        self,
        table: str,
        dataset: str | None,
        bq_schema: list[bigquery.SchemaField],
        time_partitioning: bigquery.TimePartitioning | None = None,
        description: str | None = None,
        clustering: list[str] | None = None,
    ) -> None:
        """Create a BigQuery table with an explicit schema, unless one just appeared.

        Two runs writing different partitions of the same new table race on its
        creation (a backfill, or a queue burst after downtime): whichever loses
        gets a 409 from BigQuery, which is not an error for it, since the table
        it wanted now exists with the same schema, so it loads into that one.

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            bq_schema: BigQuery field definitions.
            time_partitioning: Time partitioning spec, if the asset is partitioned.
            description: Table description (the asset's description).
            clustering: Clustering columns, if the asset's storage declares any.
        """
        bq_table = bigquery.Table(self._table_ref(table, dataset), schema=bq_schema)
        bq_table.time_partitioning = time_partitioning
        bq_table.clustering_fields = clustering
        bq_table.description = description
        with suppress(Conflict):  # Created by a concurrent run of the same asset
            self.client.create_table(bq_table)

    def _sync_table_metadata(
        self,
        bq_table: bigquery.Table,
        bq_schema: list[bigquery.SchemaField] | None,
        description: str | None,
    ) -> None:
        """Push field and table descriptions onto an existing table.

        Keeps BigQuery metadata in sync when descriptions change on the asset
        or its schema after the table was created.  Only descriptions are
        updated (types, modes, and partitioning are immutable here), empty
        descriptions never clear existing ones, and no API call is made when
        nothing changed.

        Args:
            bq_table: The existing table.
            bq_schema: Field definitions carrying the wanted descriptions.
            description: Wanted table description (the asset's description).
        """
        update_fields = []
        if bq_schema is not None:
            merged, changed = _merge_field_descriptions(bq_table.schema, bq_schema)
            if changed:
                bq_table.schema = merged
                update_fields.append("schema")
        if description and bq_table.description != description:
            bq_table.description = description
            update_fields.append("description")
        if update_fields:
            self.client.update_table(bq_table, update_fields)

    def _ensure_dataset(self, dataset: str | None) -> None:
        """Create the BigQuery dataset if it does not already exist.

        Args:
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
        """
        ds = self._resolve_dataset(dataset)
        dataset_ref = bigquery.DatasetReference(self.project, ds)
        try:
            self.client.get_dataset(dataset_ref)
        except NotFound:
            bq_dataset = bigquery.Dataset(dataset_ref)
            bq_dataset.location = self.client.location
            with suppress(Conflict):  # Created by a concurrent asset, already exists
                self.client.create_dataset(bq_dataset)

    # -- Views -----------------------------------------------------------------

    def table_parts(self, table: str, dataset: str | None) -> tuple[str, str, str]:
        """The project, dataset and table a reference names.

        Args:
            table: Table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.

        Returns:
            ``(project, dataset, table)``.
        """
        return (self.project, self._resolve_dataset(dataset), table)

    def qualified_name(self, table: str, dataset: str | None) -> str:
        """The whole path in one pair of backticks, the form a wildcard table needs.

        Args:
            table: Table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.

        Returns:
            The path ``project.dataset.table`` wrapped in backticks.
        """
        return f"`{self._table_ref(table, dataset)}`"

    def replace_view(self, table: str, dataset: str | None, sql: str) -> None:
        """Create or replace a view, creating its dataset first.

        A view whose query is already ``sql`` is left alone: a backfill
        recreates every view once per partition, and BigQuery rate-limits
        metadata updates.

        Args:
            table: The view's name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            sql: The view's query.
        """
        existing = self._get_table(table, dataset)
        if existing is not None and existing.view_query == sql:
            return
        self._ensure_dataset(dataset)
        self.client.query(f"CREATE OR REPLACE VIEW {self.qualified_name(table, dataset)} AS {sql}").result()

    def reaches(self, other: Destination) -> bool:
        """Whether *other* is a BigQuery destination in the same location.

        BigQuery queries across projects but not across locations.

        Args:
            other: The destination holding an upstream's table.

        Returns:
            True for BigQuery in the same location.
        """
        return isinstance(other, BigQueryDestination) and other.location == self.location

    # -- DatabaseDestination hooks ---------------------------------------------

    def write(self, context: IOContext, data: Any) -> None:
        """Write data: a window as `DatabaseDestination.write` does, the whole table in one replacing load job.

        A window's partitions are deleted, then the data appended. The whole
        table (no window: an unpartitioned asset, or an editable one saved
        from the app) is replaced by one ``WRITE_TRUNCATE`` load job, which
        BigQuery applies whole or not at all: a failed load leaves the
        previous rows in place, where a delete followed by a load would leave
        the table empty. No rows truncate the table, which is created first
        when missing.

        Args:
            context: IO context carrying the target asset, the window and the effective schema.
            data: The data to write, in its native representation.
        """
        if context.window is not None:
            super().write(context, data)
            return
        if is_empty(data) and context.schema is None:
            return
        table, dataset = self._target(context)
        self._load_rows(table, dataset, data, context, replace=True)

    # -- Incremental tables ----------------------------------------------------

    tracks_modification: ClassVar[bool] = True

    def partition_modified(self, parts: tuple[str, ...], partition: Partition | None) -> datetime.datetime | None:
        """When a table, one of its day partitions or one shard of a ``*`` table last changed.

        Metadata calls only, never a query: a shard is a table of its own, and
        a partition is read through its decorator (``table$YYYYMMDD``), which
        BigQuery answers with that partition's own modification time.

        Args:
            parts: ``(project, dataset, table)``.
            partition: The day (the shard's day for a ``*`` table), ``None`` for the whole table.

        Returns:
            The instant, ``None`` when the table, shard or partition does not exist or holds no rows.
        """
        project, dataset, table = parts
        day = f"{partition.value:%Y%m%d}" if isinstance(partition, TimePartition) else None
        if table.endswith("*"):
            if day is None:
                return None
            name = f"{table.removesuffix('*')}{day}"
        else:
            name = table
            try:
                partitioned = self.client.get_table(f"{project}.{dataset}.{table}").time_partitioning is not None
            except NotFound:
                return None
            if partitioned and day is not None:
                name = f"{table}${day}"
        try:
            found = self.client.get_table(f"{project}.{dataset}.{name}")
        except NotFound:
            return None
        return found.modified if found.num_rows else None

    def changed_days(self, parts: tuple[str, ...], since: datetime.datetime) -> list[datetime.date] | None:
        """The day partitions of a table modified after an instant, from ``INFORMATION_SCHEMA.PARTITIONS``.

        One metadata query on the table's own dataset, which BigQuery bills at
        its 10 MB minimum and never as a scan of the table.

        Args:
            parts: ``(project, dataset, table)`` of a day-partitioned table.
            since: The instant.

        Returns:
            The days, oldest first; empty when none changed.
        """
        project, dataset, table = parts
        job = self.client.query(
            "SELECT PARSE_DATE('%Y%m%d', partition_id) AS day "
            f"FROM `{project}.{dataset}.INFORMATION_SCHEMA.PARTITIONS` "
            "WHERE table_name = @table AND REGEXP_CONTAINS(partition_id, r'^[0-9]{8}$') "
            "AND last_modified_time > @since ORDER BY day",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("table", "STRING", table),
                    bigquery.ScalarQueryParameter("since", "TIMESTAMP", since),
                ]
            ),
        )
        return [row.day for row in job.result()]

    def stored_otherwise(self, asset: Any) -> bool:
        """Whether a table rebuilt whole is partitioned or clustered other than its storage declares.

        Its next write replaces it, so the query writing it must not read it.

        Args:
            asset: An asset stored as a table.

        Returns:
            True when the unpartitioned incremental table exists with another layout.
        """
        if asset.partitioning is not None or not _incremental(asset):
            return False
        existing = self._get_table(asset.table, asset.dataset or None)
        if existing is None or existing.table_type == "VIEW":
            return False
        return _layout(existing) != _wanted_layout(asset)

    def write_query(self, context: IOContext, query: Any) -> None:
        """Write a query's result: a window as `DatabaseDestination.write_query` does, the whole table in one statement.

        The whole table is replaced by one statement that BigQuery applies
        whole or not at all, as a load job replaces it (see `_query_rows`);
        so is one day partition, by a query job writing to ``table$YYYYMMDD``.

        Args:
            context: IO context carrying the target asset, the window and the declared schema.
            query: SQL text in BigQuery's dialect, or a `Compilable` rendered for it.
        """
        table, dataset = self._target(context)
        partition = _single_day(context)
        if partition is not None:
            self._query_rows(table, dataset, self._sql(query), context, replace=True, partition=partition)
            return
        if context.window is not None:
            super().write_query(context, query)
            return
        self._query_rows(table, dataset, self._sql(query), context, replace=True)

    def insert(self, table: str, dataset: str | None, data: Any, context: IOContext) -> None:
        """Append data to a table through one Parquet load job, whatever its representation (see `_load_rows`).

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            data: The data in its native representation.
            context: IO context carrying the asset and effective schema.
        """
        self._load_rows(table, dataset, data, context, replace=False)

    def insert_query(self, table: str, dataset: str | None, sql: str, context: IOContext) -> None:
        """Insert a query's result into a table through one statement (see `_query_rows`).

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            sql: The query, in BigQuery's dialect.
            context: IO context carrying the asset and its declared schema.
        """
        self._query_rows(table, dataset, sql, context, replace=False)

    def _query_rows(
        self,
        table: str,
        dataset: str | None,
        sql: str,
        context: IOContext,
        *,
        replace: bool,
        partition: TimePartition | None = None,
    ) -> None:
        """Run a query into the declared table as one statement, inserting its result or replacing every row.

        A view of the same name is dropped once the query compiles (a dry
        run), so a query that cannot run leaves the view in place. A missing
        table is created from the declared schema with the asset's
        partitioning and description; an existing one gains the declared
        columns it lacks. The statement inserts by the schema's column names,
        so the table keeps the declared types, modes and descriptions rather
        than taking the query's. Replacing is one ``MERGE`` that deletes every
        row and inserts the query's, which BigQuery applies whole or not at all.

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            sql: The query, in BigQuery's dialect.
            context: IO context carrying the asset and its declared schema.
            replace: Whether the statement replaces every row rather than
                inserting next to them.
            partition: The one day partition to replace, written by a query job
                to ``table$YYYYMMDD`` with ``WRITE_TRUNCATE``, atomic and in one
                job; ``None`` for the whole table.
        """
        assert context.schema is not None
        specs = context.schema.field_specs()
        bq_schema = to_fields(specs)
        description = _asset_description(context.asset)
        columns = ", ".join(f"`{spec.name}`" for spec in specs)
        select = f"SELECT {columns} FROM ({sql})"

        bq_table = self._get_table(table, dataset)
        if bq_table is not None and bq_table.table_type == "VIEW":
            self.client.query(select, job_config=bigquery.QueryJobConfig(dry_run=True))
            self.client.delete_table(bq_table, not_found_ok=True)
            bq_table = None
        rebuilt_whole = context.asset.partitioning is None and _incremental(context.asset)
        if bq_table is not None and rebuilt_whole and _layout(bq_table) != _wanted_layout(context.asset):
            # rebuilt whole anyway, so a table stored another way is replaced rather than refused
            self.client.delete_table(bq_table, not_found_ok=True)
            bq_table = None
        if bq_table is None:
            self._ensure_dataset(dataset)
            created_schema = bq_schema
            if _incremental(context.asset):
                # nested records a schema declares loosely (a dict, a list) take the query's own types
                dry = self.client.query(select, job_config=bigquery.QueryJobConfig(dry_run=True))
                created_schema = list(dry.schema or bq_schema)
            stored = _storage_partition(context.asset)
            time_partitioning = (
                bigquery.TimePartitioning(field=stored)
                if stored is not None
                else _time_partitioning(context.asset.partitioning, bq_schema)
            )
            self._create_table(
                table,
                dataset,
                created_schema,
                time_partitioning=time_partitioning,
                description=description,
                clustering=_clustering(context.asset),
            )
            if created_schema is not bq_schema:
                created = self._get_table(table, dataset)
                if created is not None:
                    self._sync_table_metadata(created, bq_schema, description)
        else:
            self._sync_table_metadata(self._add_columns(bq_table, bq_schema), bq_schema, description)

        labels = {"interloper_asset": context.asset.key[:63]}
        if partition is not None:
            config = bigquery.QueryJobConfig(
                destination=f"{self._table_ref(table, dataset)}${partition.value:%Y%m%d}",
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                labels=labels,
            )
            self.client.query(select, job_config=config).result()
            return
        target = self.qualified_name(table, dataset)
        if replace:
            statement = (
                f"MERGE {target} USING ({select}) ON FALSE "
                f"WHEN NOT MATCHED BY SOURCE THEN DELETE WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({columns})"
            )
        else:
            statement = f"INSERT INTO {target} ({columns}) {select}"
        self.client.query(statement, job_config=bigquery.QueryJobConfig(labels=labels)).result()

    def _add_columns(self, bq_table: bigquery.Table, bq_schema: list[bigquery.SchemaField]) -> bigquery.Table:
        """Add the declared columns a table lacks, each as ``NULLABLE``.

        BigQuery adds a column to an existing table only as ``NULLABLE``: the
        rows already there have no value for it.

        Args:
            bq_table: The existing table.
            bq_schema: The declared field definitions.

        Returns:
            The table as updated, or as it was when it lacked no column.
        """
        present = {field.name for field in bq_table.schema}
        missing = [
            bigquery.SchemaField.from_api_repr({**field.to_api_repr(), "mode": "NULLABLE"})
            for field in bq_schema
            if field.name not in present
        ]
        if not missing:
            return bq_table
        bq_table.schema = [*bq_table.schema, *missing]
        return self.client.update_table(bq_table, ["schema"])

    def _load_rows(self, table: str, dataset: str | None, data: Any, context: IOContext, *, replace: bool) -> None:
        """Load data into a table through one Parquet load job, appending it or replacing every row.

        The data is converted to a DataFrame (``TableData.from_data(data).to("dataframe")``)
        and loaded with ``load_table_from_dataframe``. The effective schema
        from the IO context (declared on the asset, or inferred during
        conform) drives both table DDL and the load job's schema, so the
        table shape is deterministic and stable across partitions. Without a
        schema, the load job creates the table from the frame's dtypes.

        New tables are created with the asset's partitioning (time
        partitioning on the partition column at the asset's granularity) and
        carry field and table descriptions; on existing tables, descriptions
        are kept in sync, again after a replacing load. A replacing load
        restates the table's partitioning, which BigQuery requires of a load
        that replaces a partitioned table. No rows start no load job: they
        create the table, and, when replacing, truncate it.

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            data: The data in its native representation.
            context: IO context carrying the asset and effective schema.
            replace: Whether the load replaces every row (``WRITE_TRUNCATE``)
                rather than appending to them.
        """
        frame = TableData.from_data(data).to("dataframe")
        bq_schema = to_fields(context.schema.field_specs()) if context.schema is not None else None
        description = _asset_description(context.asset)
        partitioning = context.asset.partitioning

        bq_table = self._get_table(table, dataset)
        if bq_table is not None:
            self._sync_table_metadata(bq_table, bq_schema, description)
            time_partitioning = bq_table.time_partitioning if replace else None
        elif bq_schema is not None:
            self._ensure_dataset(dataset)
            created = _time_partitioning(partitioning, bq_schema)
            self._create_table(table, dataset, bq_schema, time_partitioning=created, description=description)
            time_partitioning = created if replace else None
        else:
            self._ensure_dataset(dataset)
            time_partitioning = _time_partitioning(partitioning, None)

        if frame.empty:
            if replace:
                self.delete(table, dataset, None)
            return
        self._load(
            self._table_ref(table, dataset),
            frame,
            bq_schema,
            time_partitioning=time_partitioning,
            allow_field_addition=not replace and context.asset.schema is not None,
            replace=replace,
        )
        if replace:
            replaced = self._get_table(table, dataset)
            if replaced is not None:
                self._sync_table_metadata(replaced, bq_schema, description)

    def _load(
        self,
        ref: str,
        df: pd.DataFrame,
        bq_schema: list[bigquery.SchemaField] | None,
        time_partitioning: bigquery.TimePartitioning | None = None,
        *,
        allow_field_addition: bool = False,
        replace: bool = False,
    ) -> None:
        """Load a DataFrame via a Parquet load job.

        When a schema is available, columns are aligned to it: extra columns
        are dropped (with a warning) and the load job receives explicit field
        types, so pyarrow casts values (including ``NaN`` → ``NULL``) instead
        of relying on dtype autodetection. A load behind a declared schema may
        add the columns that schema gained since the table was created: the
        asset's contract changed, and conform already shaped the data to it.
        An inferred schema never grows a table, since a column BigQuery does
        not know is then drift in the data.

        Args:
            ref: Fully-qualified table reference.
            df: The DataFrame to load.
            bq_schema: BigQuery field definitions, or ``None`` to autodetect.
            time_partitioning: Partitioning spec for the table the load job is
                about to create, or replaces; ``None`` when it appends to an
                existing table.
            allow_field_addition: Whether the asset declares the schema the
                load carries, so new declared columns may be added to the
                table; defaults to ``False``. A replacing load takes the job's
                schema whole and takes no schema update option.
            replace: Whether the load replaces every row of the table
                (``WRITE_TRUNCATE``) rather than appending; defaults to ``False``.
        """
        disposition = bigquery.WriteDisposition.WRITE_TRUNCATE if replace else bigquery.WriteDisposition.WRITE_APPEND
        job_config = bigquery.LoadJobConfig(write_disposition=disposition)
        if time_partitioning is not None:
            job_config.time_partitioning = time_partitioning
        if allow_field_addition and bq_schema is not None:
            job_config.schema_update_options = [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]

        if bq_schema is not None:
            schema_columns = [field.name for field in bq_schema]
            extras = [str(c) for c in df.columns if str(c) not in schema_columns]
            if extras:
                warnings.warn(
                    f"Columns {extras} are not in the schema for '{ref}' and will not be written.",
                    UserWarning,
                    stacklevel=2,
                )
            present = [c for c in schema_columns if c in df.columns]
            df = df[present]
            job_config.schema = [field for field in bq_schema if field.name in present]

        # The client deprecates this in favour of pandas_gbq.to_gbq(), which
        # wraps this same call without exposing the job config we rely on.
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=PendingDeprecationWarning, module="google.cloud.bigquery")
            job = self.client.load_table_from_dataframe(df, ref, job_config=job_config)
        job.result()

    def delete(self, table: str, dataset: str | None, where: PartitionFilter | None) -> None:
        """Delete the rows a filter selects, or truncate the table.

        A table that does not exist has nothing to delete, nor has a view,
        which a query's write replaces with a table.

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            where: The rows to delete; ``None`` for the whole table.
        """
        bq_table = self._get_table(table, dataset)
        if bq_table is None or bq_table.table_type == "VIEW":
            return
        ref = self._table_ref(table, dataset)
        if where is None:
            self.client.query(f"TRUNCATE TABLE `{ref}`").result()
            return
        predicate, parameters = _predicate(bq_table, where)
        job_config = bigquery.QueryJobConfig(query_parameters=parameters)
        self.client.query(f"DELETE FROM `{ref}` WHERE {predicate}", job_config=job_config).result()

    def select(self, table: str, dataset: str | None, where: PartitionFilter | None) -> pd.DataFrame:
        """Select the rows a filter selects, or every row, as a DataFrame.

        The client builds the frame from the query's Arrow result, so column
        types survive the read without a pass through Python records.

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            where: The rows to select; ``None`` for the whole table.

        Returns:
            The selected rows.

        Raises:
            DataNotFoundError: If the table does not exist yet.
        """
        bq_table = self._get_table(table, dataset)
        ref = self._table_ref(table, dataset)
        if bq_table is None:
            raise DataNotFoundError(f"Table '{ref}' does not exist. Has the asset been materialized?")
        if where is None:
            return self.client.query(f"SELECT * FROM `{ref}`").result().to_dataframe()
        predicate, parameters = _predicate(bq_table, where)
        job_config = bigquery.QueryJobConfig(query_parameters=parameters)
        query = self.client.query(f"SELECT * FROM `{ref}` WHERE {predicate}", job_config=job_config)
        return query.result().to_dataframe()

    def head(self, context: IOContext, limit: int) -> pd.DataFrame:
        """Read at most *limit* rows of the asset's table, listing them rather than querying when it can.

        A table's rows are listed through the API, which scans nothing and
        costs nothing; a wildcard reference (``events_*``) lists the newest of
        the tables it covers, the last by name. A view, or a window, is
        queried with a ``LIMIT``, and the query may bill at most
        `PREVIEW_BYTES_BILLED`: BigQuery refuses one that would scan more,
        rather than billing a huge scan for a preview.

        Args:
            context: IO context carrying the target asset, the window and the effective schema.
            limit: The most rows to return.

        Returns:
            The rows, as a DataFrame.

        Raises:
            DataNotFoundError: If the table does not exist yet, or a wildcard
                covers no table.
        """
        table, dataset = self._target(context)
        if table.endswith("*"):
            shards = self._shards(table, dataset)
            if not shards:
                raise DataNotFoundError(f"No table matches '{self._table_ref(table, dataset)}'")
            table = max(shards)
        bq_table = self._get_table(table, dataset)
        ref = self._table_ref(table, dataset)
        if bq_table is None:
            raise DataNotFoundError(f"Table '{ref}' does not exist. Has the asset been materialized?")
        where = self._where(context)
        if where is None and bq_table.table_type == "TABLE":
            return self.client.list_rows(bq_table, max_results=limit).to_dataframe()
        query = f"SELECT * FROM `{ref}`"
        job_config = bigquery.QueryJobConfig(maximum_bytes_billed=PREVIEW_BYTES_BILLED)
        if where is not None:
            predicate, parameters = _predicate(bq_table, where)
            job_config.query_parameters = parameters
            query += f" WHERE {predicate}"
        return self.client.query(f"{query} LIMIT {int(limit)}", job_config=job_config).result().to_dataframe()

    # -- Introspection ---------------------------------------------------------

    def count(self, table: str, dataset: str | None, column: str) -> dict[str, int]:
        """Return row counts grouped by partition column via BigQuery SQL.

        Args:
            table: Target table name.
            dataset: The BigQuery dataset, or ``None`` for the destination's default.
            column: Column to group by.

        Returns:
            Mapping from partition value (as string) to row count.

        Raises:
            DataNotFoundError: If the table does not exist.
        """
        if not self.has_table(table, dataset):
            ref = self._table_ref(table, dataset)
            raise DataNotFoundError(f"Table '{ref}' does not exist. Has the asset been materialized?")

        ref = self._table_ref(table, dataset)
        query = f"SELECT CAST(`{column}` AS STRING) AS partition_value, COUNT(*) AS cnt FROM `{ref}` GROUP BY 1"
        rows = self.client.query(query).result()
        return {row["partition_value"]: row["cnt"] for row in rows}


# -- Utility functions ---------------------------------------------------------


def _asset_description(asset: Any) -> str | None:
    """Return the asset's description (its class docstring), cleaned.

    This mirrors how ``Component.definition()`` derives descriptions.

    Args:
        asset: The asset whose docstring is read.

    Returns:
        The cleaned docstring, or ``None`` when the asset has none.
    """
    doc = type(asset).__doc__
    return inspect.cleandoc(doc) if doc else None


# BigQuery time partitioning only supports DATE / DATETIME / TIMESTAMP columns.
_GRANULARITY_TO_BQ_TYPE = {
    TimeGranularity.HOUR: bigquery.TimePartitioningType.HOUR,
    TimeGranularity.DAY: bigquery.TimePartitioningType.DAY,
    TimeGranularity.MONTH: bigquery.TimePartitioningType.MONTH,
    TimeGranularity.YEAR: bigquery.TimePartitioningType.YEAR,
}


def _single_day(context: IOContext) -> TimePartition | None:
    """The one day partition an incremental table's write covers, when it is partitioned by day.

    Args:
        context: The write's IO context.

    Returns:
        The partition, or ``None`` for any other write.
    """
    config = context.asset.partitioning
    if not _incremental(context.asset):
        return None
    if not isinstance(config, TimePartitionConfig) or config.granularity is not TimeGranularity.DAY:
        return None
    window = context.window
    if window is None or len(window.partitions) != 1:
        return None
    partition = window.partitions[0]
    return partition if isinstance(partition, TimePartition) else None


def _incremental(asset: Any) -> bool:
    """Whether the asset is an incremental table, which opts into per-day writes and layout replacement.

    Args:
        asset: An asset.

    Returns:
        True for ``il.Table(incremental=True)``.
    """
    return bool(getattr(asset.storage, "incremental", False))


def _layout(table: bigquery.Table) -> tuple[str | None, list[str] | None]:
    """How a table is stored: its time partition column and its clustering columns.

    Args:
        table: An existing table.

    Returns:
        ``(partition column, clustering columns)``, each ``None`` when absent.
    """
    partitioning = table.time_partitioning
    return (partitioning.field if partitioning is not None else None, table.clustering_fields or None)


def _wanted_layout(asset: Any) -> tuple[str | None, list[str] | None]:
    """How an incremental table should be stored: its partition column and its clustering columns.

    Args:
        asset: An asset stored as a table.

    Returns:
        ``(partition column, clustering columns)``, each ``None`` when absent.
    """
    config = asset.partitioning
    column = config.column if config is not None else _storage_partition(asset)
    return (column, _clustering(asset))


def _clustering(asset: Any) -> list[str] | None:
    """The clustering columns the asset's storage declares.

    Args:
        asset: An asset.

    Returns:
        The columns, or ``None`` for none.
    """
    return list(getattr(asset.storage, "cluster_by", ())) or None


def _storage_partition(asset: Any) -> str | None:
    """The date column an unpartitioned asset's table is still partitioned on, as its storage declares.

    Args:
        asset: An asset.

    Returns:
        The column, or ``None``.
    """
    return getattr(asset.storage, "partition_by", None) if asset.partitioning is None else None


def _time_partitioning(
    config: PartitionConfig | None,
    bq_schema: list[bigquery.SchemaField] | None,
) -> bigquery.TimePartitioning | None:
    """Resolve the asset's partition config into a BigQuery time partitioning spec.

    Partitioning at the asset's declared granularity, when BigQuery supports
    it: the column must be DATE / DATETIME / TIMESTAMP, and hourly requires a
    sub-day type (BigQuery rejects HOUR partitioning on a DATE column). When
    the column type is known (from the schema) and does not support the
    granularity, or the config is not time-based and no schema is available,
    returns ``None`` — the table is created unpartitioned, which is always
    valid.

    Args:
        config: The asset's partition config, if any.
        bq_schema: The table's field definitions, when known.

    Returns:
        A ``TimePartitioning`` at the asset's granularity, or ``None``.
    """
    if config is None:
        return None

    granularity = config.granularity if isinstance(config, TimePartitionConfig) else TimeGranularity.DAY
    if bq_schema is not None:
        field = next((f for f in bq_schema if f.name == config.column), None)
        unsupported = (
            field is None
            or field.field_type not in TIME_PARTITIONABLE
            or (granularity is TimeGranularity.HOUR and field.field_type == "DATE")
        )
        if unsupported:
            if isinstance(config, TimePartitionConfig):
                reason = (
                    "missing from the schema"
                    if field is None
                    else f"of type {field.field_type}"
                    + (" (hourly partitioning needs DATETIME or TIMESTAMP)" if field.field_type == "DATE" else "")
                )
                warnings.warn(
                    f"Partition column '{config.column}' is {reason}; the BigQuery table will not be time-partitioned.",
                    UserWarning,
                    stacklevel=2,
                )
            return None
    elif not isinstance(config, TimePartitionConfig):
        return None

    return bigquery.TimePartitioning(type_=_GRANULARITY_TO_BQ_TYPE[granularity], field=config.column)


def _merge_field_descriptions(
    existing: Sequence[bigquery.SchemaField],
    desired: Sequence[bigquery.SchemaField],
) -> tuple[list[bigquery.SchemaField], bool]:
    """Overlay desired field descriptions onto an existing table schema.

    Only descriptions are touched — types and modes stay as they are in the
    table, so the result is always a valid ``update_table`` schema.  Empty
    desired descriptions never clear an existing one (e.g. set manually in
    the BigQuery console).

    Args:
        existing: The table's current field definitions.
        desired: Field definitions carrying the wanted descriptions.

    Returns:
        The merged field list and whether anything changed.
    """
    desired_by_name = {f.name: f for f in desired}
    merged: list[bigquery.SchemaField] = []
    changed = False
    for field in existing:
        want = desired_by_name.get(field.name)
        if want is None:
            merged.append(field)
            continue
        api = field.to_api_repr()
        if want.description and want.description != field.description:
            api["description"] = want.description
            changed = True
        if field.field_type == "RECORD" and want.fields:
            sub_fields, sub_changed = _merge_field_descriptions(field.fields, want.fields)
            if sub_changed:
                api["fields"] = [f.to_api_repr() for f in sub_fields]
                changed = True
        merged.append(bigquery.SchemaField.from_api_repr(api))
    return merged, changed


# BigQuery column type -> query parameter type, for partition predicates.
def _predicate(
    bq_table: bigquery.Table, where: PartitionFilter
) -> tuple[str, list[bigquery.ScalarQueryParameter | bigquery.ArrayQueryParameter]]:
    """Render a partition filter as a parameterised SQL predicate.

    Args:
        bq_table: The target table, for the column's type.
        where: The filter to render.

    Returns:
        The predicate text and the typed parameters it names.
    """
    column = where.column
    if where.values is not None:
        return f"`{column}` IN UNNEST(@partition_values)", [_partition_params(bq_table, column, where.values)]
    assert where.bounds is not None
    start, end = where.bounds
    return (
        f"`{column}` >= @partition_start AND `{column}` < @partition_end",
        [
            _partition_param(bq_table, column, start, name="partition_start"),
            _partition_param(bq_table, column, end, name="partition_end"),
        ],
    )


def _partition_params(
    bq_table: bigquery.Table,
    column: str,
    values: tuple[Any, ...],
) -> bigquery.ArrayQueryParameter:
    """Build the array parameter a membership predicate names, typed from the table.

    Each value is coerced exactly as `_partition_param` coerces a scalar, so the array's type
    and elements match the column.

    Args:
        bq_table: The target table (for column type lookup).
        column: Partition column name.
        values: The partition values.

    Returns:
        An array parameter named ``partition_values``.
    """
    scalars = [_partition_param(bq_table, column, value) for value in values]
    return bigquery.ArrayQueryParameter("partition_values", scalars[0].type_, [scalar.value for scalar in scalars])


def _partition_param(
    bq_table: bigquery.Table,
    column: str,
    value: Any,
    name: str = "partition_value",
) -> bigquery.ScalarQueryParameter:
    """Build a partition-predicate query parameter, typed from the table.

    Partition values arrive as strings (``Partition.key``) or as the period
    bounds of a time partition (dates/datetimes), but the column may be
    DATE / TIMESTAMP / INTEGER — BigQuery does not coerce a STRING parameter
    in a comparison predicate, so the parameter type must match the actual
    column type.  Falls back to inferring from the value when the column is
    not in the table schema.

    Args:
        bq_table: The target table (for column type lookup).
        column: Partition column name.
        value: Partition value or bound.
        name: The query parameter's name.

    Returns:
        A scalar parameter with the matching type.
    """
    field = next((f for f in bq_table.schema if f.name == column), None)
    param_type = parameter_type(field.field_type) if field is not None else column_type(type(value))
    if param_type in ("TIMESTAMP", "DATETIME") and isinstance(value, str):
        # The client serializes these from datetime objects; a date-only
        # string like "2024-01-01" (a TimePartition id) fails to format.
        with suppress(ValueError):
            value = datetime.datetime.fromisoformat(value)
    if (
        param_type in ("TIMESTAMP", "DATETIME")
        and isinstance(value, datetime.date)
        and not isinstance(value, datetime.datetime)
    ):
        # A date bound against a datetime-typed column: promote to midnight so
        # the client serializes it in the parameter's declared type.
        value = datetime.datetime(value.year, value.month, value.day)
    if param_type == "DATE" and isinstance(value, datetime.datetime):
        # A datetime bound against a DATE column loses sub-day precision by
        # definition; the caller guards hourly-on-DATE at table creation.
        value = value.date()
    if param_type == "STRING" and not isinstance(value, str):
        value = _iso_string(value)
    return bigquery.ScalarQueryParameter(name, param_type, value)


def _iso_string(value: Any) -> str:
    """Render a bound as an ISO-8601 string for STRING-typed columns.

    Args:
        value: The bound to render.

    Returns:
        The ISO rendering of *value*.
    """
    return value.isoformat() if isinstance(value, (datetime.date, datetime.datetime)) else str(value)
