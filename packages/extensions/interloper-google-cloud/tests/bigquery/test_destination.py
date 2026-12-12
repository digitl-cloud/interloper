"""Tests for BigQueryDestination."""

import datetime
import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import interloper as il
import pytest
from google.api_core.exceptions import BadRequest, NotFound
from google.cloud import bigquery
from interloper.destination import IOContext, TableReference
from interloper.errors import ConfigError, DataNotFoundError
from interloper.partitioning import PartitionFilter
from interloper.schema import Schema
from pydantic import BaseModel, Field

from interloper_google_cloud.bigquery.destination import (
    PREVIEW_BYTES_BILLED,
    BigQueryDestination,
    _merge_field_descriptions,
    _partition_param,
    _time_partitioning,
)
from interloper_google_cloud.bigquery.types import to_fields
from interloper_google_cloud.connection import GoogleCloudConnection

# A minimal service account key JSON for testing.
_SA_KEY = json.dumps({"type": "service_account", "project_id": "test-proj"})


def _make_destination(**overrides: Any) -> tuple[BigQueryDestination, MagicMock]:
    """Create a BigQueryDestination with mocked GCP clients.

    Args:
        **overrides: Destination fields to override on the instance.

    Returns:
        The destination and its mocked BigQuery client.

    """
    project = overrides.pop("_project", "test-proj")
    destination_id = overrides.pop("_id", "test")
    mock_client = MagicMock()
    mock_client.project = project
    mock_client.location = "EU"

    conn = GoogleCloudConnection(id="test-connection", service_account_key=_SA_KEY)

    dest = BigQueryDestination(
        id=destination_id,
        project=project,
        location="EU",
        default_dataset=overrides.get("dataset"),
        connection=conn,
    )
    object.__setattr__(dest, "client", mock_client)  # noqa: PLC2801 - bypasses pydantic's __setattr__

    # By default, the table "exists" with an empty schema and no description,
    # so the metadata-sync path is a no-op unless a test configures otherwise.
    mock_client.get_table.return_value.schema = []
    mock_client.get_table.return_value.description = None

    return dest, mock_client


# -- insert --------------------------------------------------------------------


class TestInsert:
    """Every representation reaches BigQuery through one DataFrame load job."""

    def test_rows_are_converted_to_a_dataframe(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        rows = [{"campaign_id": 123, "cost": 1.5}, {"campaign_id": 456, "cost": 2.5}]

        dest.insert("tbl", "ds", rows, _ctx(_plain_asset(), None))

        sent_df, ref = mock_client.load_table_from_dataframe.call_args.args
        assert ref == "test-proj.ds.tbl"
        pd.testing.assert_frame_equal(sent_df, pd.DataFrame(rows))
        assert not mock_client.load_table_from_json.called

    def test_a_dataframe_is_loaded_as_is(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        df = pd.DataFrame([{"campaign_id": 123, "cost": 1.5}])

        dest.insert("tbl", "ds", df, _ctx(_plain_asset(), None))

        assert mock_client.load_table_from_dataframe.call_args.args[0] is df


# -- _resolve_dataset ----------------------------------------------------------


class TestResolveDataset:
    """Dataset resolution from schema parameter and dataset."""

    def test_schema_takes_precedence(self):
        dest, _ = _make_destination(dataset="fallback")
        assert dest._resolve_dataset("explicit") == "explicit"

    def test_falls_back_to_dataset(self):
        dest, _ = _make_destination(dataset="fallback")
        assert dest._resolve_dataset(None) == "fallback"

    def test_raises_when_both_none(self):
        dest, _ = _make_destination()
        with pytest.raises(ConfigError, match="BigQueryDestination requires a dataset"):
            dest._resolve_dataset(None)

    def test_empty_string_schema_falls_back(self):
        """Empty string is falsy, so it should fall back to dataset."""
        dest, _ = _make_destination(dataset="fallback")
        assert dest._resolve_dataset("") == "fallback"


# -- _ensure_dataset -----------------------------------------------------------


class TestEnsureDataset:
    """A missing dataset is created, and one created concurrently is not an error."""

    def test_a_missing_dataset_is_created_in_the_client_location(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_dataset.side_effect = NotFound("nope")
        dest._ensure_dataset(None)
        (created,), _ = mock_client.create_dataset.call_args
        assert (created.dataset_id, created.location) == ("ds", "EU")

    def test_a_dataset_created_by_a_concurrent_asset_is_not_an_error(self):
        from google.cloud.exceptions import Conflict, NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_dataset.side_effect = NotFound("nope")
        mock_client.create_dataset.side_effect = Conflict("Already Exists: Dataset test-proj:ds")
        dest._ensure_dataset(None)
        mock_client.create_dataset.assert_called_once()


# -- _table_ref ----------------------------------------------------------------


class TestTableRef:
    """Fully-qualified BigQuery table reference construction."""

    def test_with_explicit_schema(self):
        dest, _ = _make_destination(dataset="default_ds")
        assert dest._table_ref("my_table", "explicit_ds") == "test-proj.explicit_ds.my_table"

    def test_with_dataset(self):
        dest, _ = _make_destination(dataset="default_ds")
        assert dest._table_ref("my_table", None) == "test-proj.default_ds.my_table"

    def test_raises_without_dataset(self):
        dest, _ = _make_destination()
        with pytest.raises(ConfigError):
            dest._table_ref("my_table", None)


# -- has_table -----------------------------------------------------------------


class TestHasTable:
    """Table existence is asked of the BQ client; a wildcard name by listing the dataset."""

    def test_returns_true_when_found(self):
        dest, mock_client = _make_destination(dataset="ds")
        assert dest.has_table("tbl", None) is True
        mock_client.get_table.assert_called_once_with("test-proj.ds.tbl")

    def test_returns_false_when_not_found(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")
        assert dest.has_table("tbl", None) is False

    def test_has_table_matches_a_wildcard_by_prefix(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.list_tables.return_value = [SimpleNamespace(table_id="other"), SimpleNamespace(table_id="events_1")]
        assert dest.has_table("events_*", None) is True
        mock_client.list_tables.assert_called_once_with("test-proj.ds")
        mock_client.list_tables.return_value = [SimpleNamespace(table_id="other")]
        assert dest.has_table("events_*", None) is False

    def test_has_table_is_false_for_a_wildcard_over_a_missing_dataset(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.list_tables.side_effect = NotFound("no dataset")
        assert dest.has_table("events_*", None) is False


# -- count ---------------------------------------------------------------------


class TestCount:
    """Row counts per partition come from one grouped query over an existing table."""

    def test_count_groups_rows_by_the_column(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.query.return_value.result.return_value = [
            {"partition_value": "2026-01-01", "cnt": 3},
            {"partition_value": "2026-01-02", "cnt": 5},
        ]
        assert dest.count("tbl", None, "date") == {"2026-01-01": 3, "2026-01-02": 5}
        mock_client.query.assert_called_once_with(
            "SELECT CAST(`date` AS STRING) AS partition_value, COUNT(*) AS cnt FROM `test-proj.ds.tbl` GROUP BY 1"
        )

    def test_count_raises_for_a_missing_table(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")
        with pytest.raises(DataNotFoundError, match="does not exist"):
            dest.count("tbl", None, "date")
        mock_client.query.assert_not_called()


# -- Schema-driven loads -------------------------------------------------------


class _RowSchema(Schema):
    id: int | None = Field(..., description="Row id")
    cost: float | None = Field(...)
    day: datetime.date | None = Field(...)


class _NestedModel(BaseModel):
    city: str = Field(description="City name")
    zip: str | None


class _NestedSchema(Schema):
    name: str
    tags: list[str]
    address: _NestedModel | None = Field(None, description="Postal address")


def _ctx(asset: Any, schema: type[Schema] | None) -> IOContext:
    return IOContext(asset=asset, schema=schema)


@il.asset
def _plain_asset() -> list:
    return []


@il.asset(schema=_RowSchema)
def _declared_asset() -> list:
    return []


@il.asset(partitioning=il.TimePartitionConfig(column="day"))
def _partitioned_asset() -> list:
    """Daily rows."""  # noqa: DOC201 — an asset docstring is its table description, not dev docs
    return []


class TestInsertData:
    """Schema-driven table creation and load-job configuration."""

    def test_dataframe_loads_with_explicit_schema(self):
        import numpy as np
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        df = pd.DataFrame([{"id": 1, "cost": np.nan, "day": datetime.date(2024, 1, 1)}])

        dest.insert("tbl", "ds", df, _ctx(_plain_asset(), _RowSchema))

        call = mock_client.load_table_from_dataframe.call_args
        sent_df, ref = call.args
        assert ref == "test-proj.ds.tbl"
        assert list(sent_df.columns) == ["id", "cost", "day"]
        assert [f.name for f in call.kwargs["job_config"].schema] == ["id", "cost", "day"]

    def test_dataframe_extra_columns_dropped_with_warning(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        df = pd.DataFrame([{"id": 1, "cost": 1.0, "day": datetime.date(2024, 1, 1), "extra": "x"}])

        with pytest.warns(UserWarning, match="not in the schema"):
            dest.insert("tbl", "ds", df, _ctx(_plain_asset(), _RowSchema))

        sent_df = mock_client.load_table_from_dataframe.call_args.args[0]
        assert "extra" not in sent_df.columns

    def test_table_created_from_schema_when_missing(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")

        dest.insert("tbl", "ds", [{"id": 1, "cost": 1.0, "day": None}], _ctx(_plain_asset(), _RowSchema))

        created = mock_client.create_table.call_args.args[0]
        assert [f.name for f in created.schema] == ["id", "cost", "day"]

    def test_no_rows_create_the_table_without_a_load_job(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")

        dest.insert("tbl", "ds", [], _ctx(_plain_asset(), _RowSchema))

        assert [f.name for f in mock_client.create_table.call_args.args[0].schema] == ["id", "cost", "day"]
        assert not mock_client.load_table_from_dataframe.called

    def test_rows_without_schema_let_the_load_job_create_the_table(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")

        dest.insert("tbl", "ds", [{"a": None}, {"a": 2}], _ctx(_plain_asset(), None))

        assert not mock_client.create_table.called
        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.schema is None
        assert job_config.time_partitioning is None

    def test_partitioned_rows_without_schema_carry_the_partitioning_on_the_load_job(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")
        rows = [{"day": datetime.date(2024, 1, 1), "a": 1}]

        dest.insert("tbl", "ds", rows, _ctx(_partitioned_asset(), None))

        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.time_partitioning.field == "day"
        assert job_config.time_partitioning.type_ == "DAY"

    def test_a_table_created_by_a_concurrent_run_is_loaded_into_not_an_error(self):
        from google.cloud.exceptions import Conflict, NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")
        mock_client.create_table.side_effect = Conflict("Already Exists: Table ds.tbl")

        dest.insert("tbl", "ds", [{"id": 1, "cost": 2.0, "day": None}], _ctx(_plain_asset(), _RowSchema))

        assert mock_client.create_table.called
        sent_df = mock_client.load_table_from_dataframe.call_args.args[0]
        assert sent_df.to_dict("records") == [{"id": 1, "cost": 2.0, "day": None}]

    def test_dataframe_without_schema_lets_load_job_create_table(self):
        import pandas as pd
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")

        dest.insert("tbl", "ds", pd.DataFrame([{"a": 1}]), _ctx(_plain_asset(), None))

        assert not mock_client.create_table.called
        assert mock_client.load_table_from_dataframe.called

    def test_rows_load_carries_schema(self):
        dest, mock_client = _make_destination(dataset="ds")

        dest.insert("tbl", "ds", [{"id": 1, "cost": None, "day": None}], _ctx(_plain_asset(), _RowSchema))

        call = mock_client.load_table_from_dataframe.call_args
        assert list(call.args[0].columns) == ["id", "cost", "day"]
        assert [f.name for f in call.kwargs["job_config"].schema] == ["id", "cost", "day"]


# -- Partitioning and table metadata -------------------------------------------


class TestSchemaUpdateOptions:
    """A load may add the columns a declared schema gained; inferred or absent schemas never grow a table."""

    def _job_config(self, mock_client: MagicMock) -> bigquery.LoadJobConfig:
        return mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]

    def test_a_declared_schema_lets_the_load_add_its_columns(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        df = pd.DataFrame([{"id": 1, "cost": 1.0, "day": datetime.date(2024, 1, 1)}])

        dest.insert("tbl", "ds", df, _ctx(_declared_asset(), _RowSchema))

        assert self._job_config(mock_client).schema_update_options == [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]

    def test_rows_behind_a_declared_schema_get_the_same_allowance(self):
        dest, mock_client = _make_destination(dataset="ds")

        dest.insert("tbl", "ds", [{"id": 1, "cost": 1.0, "day": None}], _ctx(_declared_asset(), _RowSchema))

        assert self._job_config(mock_client).schema_update_options == [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]

    def test_an_inferred_schema_never_grows_the_table(self):
        # Conform infers an effective schema for a schemaless asset; a column
        # BigQuery does not know is then drift in the data, not a contract change.
        dest, mock_client = _make_destination(dataset="ds")

        dest.insert("tbl", "ds", [{"id": 1, "cost": 1.0, "day": None}], _ctx(_plain_asset(), _RowSchema))

        assert self._job_config(mock_client).schema_update_options is None

    def test_no_schema_never_grows_the_table(self):
        dest, mock_client = _make_destination(dataset="ds")

        dest.insert("tbl", "ds", [{"id": 1}], _ctx(_plain_asset(), None))

        assert self._job_config(mock_client).schema_update_options is None


class TestTimePartitioning:
    """Partition config → BigQuery time partitioning spec."""

    def test_none_without_config(self):
        assert _time_partitioning(None, None) is None

    def test_time_config_with_date_column(self):
        tp = _time_partitioning(il.TimePartitionConfig(column="day"), to_fields(_RowSchema.field_specs()))
        assert tp is not None
        assert tp.type_ == "DAY"
        assert tp.field == "day"

    def test_time_config_without_schema(self):
        tp = _time_partitioning(il.TimePartitionConfig(column="date"), None)
        assert tp is not None
        assert tp.field == "date"

    def test_a_snapshot_is_time_partitioned_at_its_granularity_without_a_schema(self):
        monthly = il.SnapshotPartitionConfig(column="date", granularity=il.TimeGranularity.MONTH)

        tp = _time_partitioning(monthly, None)

        assert tp is not None
        assert (tp.type_, tp.field) == ("MONTH", "date")

    def test_generic_config_with_date_column(self):
        days = il.ListPartitionConfig(column="day", values=("2024-01-01", "2024-01-02", "2024-01-03"))
        tp = _time_partitioning(days, to_fields(_RowSchema.field_specs()))
        assert tp is not None
        assert tp.field == "day"

    def test_generic_config_without_schema(self):
        assert _time_partitioning(il.ListPartitionConfig(column="x", values=("x",)), None) is None

    def test_non_time_column_warns_and_skips(self):
        with pytest.warns(UserWarning, match="not be time-partitioned"):
            tp = _time_partitioning(il.TimePartitionConfig(column="id"), to_fields(_RowSchema.field_specs()))
        assert tp is None

    def test_missing_column_warns_and_skips(self):
        with pytest.warns(UserWarning, match="not be time-partitioned"):
            tp = _time_partitioning(il.TimePartitionConfig(column="nope"), to_fields(_RowSchema.field_specs()))
        assert tp is None

    @pytest.mark.parametrize(
        ("granularity", "bq_type"),
        [
            (il.TimeGranularity.DAY, "DAY"),
            (il.TimeGranularity.MONTH, "MONTH"),
            (il.TimeGranularity.YEAR, "YEAR"),
        ],
    )
    def test_granularity_maps_to_the_bq_partitioning_type(self, granularity, bq_type):
        config = il.TimePartitionConfig(column="day", granularity=granularity)
        tp = _time_partitioning(config, to_fields(_RowSchema.field_specs()))
        assert tp is not None
        assert tp.type_ == bq_type

    def test_hourly_on_a_date_column_warns_and_skips(self):
        # BigQuery rejects HOUR partitioning on a DATE column; falling back to
        # an unpartitioned table beats a failed create.
        config = il.TimePartitionConfig(column="day", granularity=il.TimeGranularity.HOUR)
        with pytest.warns(UserWarning, match="hourly partitioning needs DATETIME or TIMESTAMP"):
            tp = _time_partitioning(config, to_fields(_RowSchema.field_specs()))
        assert tp is None


class TestCreateTableMetadata:
    """New tables carry partitioning, field descriptions, and table description."""

    def test_table_created_with_partitioning_and_descriptions(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")

        dest.insert("tbl", "ds", [{"id": 1, "cost": 1.0, "day": None}], _ctx(_partitioned_asset(), _RowSchema))

        created = mock_client.create_table.call_args.args[0]
        assert created.time_partitioning is not None
        assert created.time_partitioning.type_ == "DAY"
        assert created.time_partitioning.field == "day"
        assert created.description == "Daily rows."
        assert {f.name: f.description for f in created.schema}["id"] == "Row id"

    def test_unpartitioned_asset_creates_unpartitioned_table(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")

        dest.insert("tbl", "ds", [{"id": 1, "cost": 1.0, "day": None}], _ctx(_plain_asset(), _RowSchema))

        created = mock_client.create_table.call_args.args[0]
        assert created.time_partitioning is None
        assert created.description is None

    def test_dataframe_without_schema_partitions_via_load_job(self):
        import pandas as pd
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")

        df = pd.DataFrame([{"id": 1, "day": datetime.date(2024, 1, 1)}])
        dest.insert("tbl", "ds", df, _ctx(_partitioned_asset(), None))

        assert not mock_client.create_table.called
        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.time_partitioning is not None
        assert job_config.time_partitioning.field == "day"

    def test_load_job_into_existing_table_has_no_partitioning_spec(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")

        df = pd.DataFrame([{"id": 1, "day": datetime.date(2024, 1, 1)}])
        dest.insert("tbl", "ds", df, _ctx(_partitioned_asset(), None))

        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.time_partitioning is None


class TestMergeFieldDescriptions:
    """Overlaying schema descriptions onto an existing table schema."""

    def test_sets_missing_description(self):
        existing = [bigquery.SchemaField("id", "INTEGER", mode="NULLABLE")]
        desired = [bigquery.SchemaField("id", "INTEGER", mode="NULLABLE", description="Row id")]
        merged, changed = _merge_field_descriptions(existing, desired)
        assert changed is True
        assert merged[0].description == "Row id"
        assert merged[0].field_type == "INTEGER"

    def test_empty_desired_never_clears_existing(self):
        existing = [bigquery.SchemaField("id", "INTEGER", description="Set in console")]
        desired = [bigquery.SchemaField("id", "INTEGER")]
        merged, changed = _merge_field_descriptions(existing, desired)
        assert changed is False
        assert merged[0].description == "Set in console"

    def test_unknown_fields_kept_untouched(self):
        existing = [bigquery.SchemaField("legacy", "STRING")]
        desired = [bigquery.SchemaField("id", "INTEGER", description="Row id")]
        merged, changed = _merge_field_descriptions(existing, desired)
        assert changed is False
        assert merged == existing

    def test_nested_record_descriptions(self):
        existing = [bigquery.SchemaField("address", "RECORD", fields=[bigquery.SchemaField("city", "STRING")])]
        desired = [
            bigquery.SchemaField(
                "address",
                "RECORD",
                fields=[bigquery.SchemaField("city", "STRING", description="City name")],
            )
        ]
        merged, changed = _merge_field_descriptions(existing, desired)
        assert changed is True
        assert merged[0].fields[0].description == "City name"

    def test_existing_table_metadata_synced_on_write(self):
        dest, mock_client = _make_destination(dataset="ds")
        existing = mock_client.get_table.return_value
        existing.schema = [
            bigquery.SchemaField("id", "INTEGER", mode="NULLABLE"),
            bigquery.SchemaField("cost", "FLOAT", mode="NULLABLE"),
            bigquery.SchemaField("day", "DATE", mode="NULLABLE"),
        ]

        dest.insert("tbl", "ds", [{"id": 1, "cost": 1.0, "day": None}], _ctx(_partitioned_asset(), _RowSchema))

        table, update_fields = mock_client.update_table.call_args.args
        assert set(update_fields) == {"schema", "description"}
        assert {f.name: f.description for f in table.schema}["id"] == "Row id"
        assert table.description == "Daily rows."

    def test_no_update_when_metadata_already_in_sync(self):
        dest, mock_client = _make_destination(dataset="ds")
        existing = mock_client.get_table.return_value
        existing.schema = [
            bigquery.SchemaField("id", "INTEGER", mode="NULLABLE", description="Row id"),
            bigquery.SchemaField("cost", "FLOAT", mode="NULLABLE"),
            bigquery.SchemaField("day", "DATE", mode="NULLABLE"),
        ]
        existing.description = "Daily rows."

        dest.insert("tbl", "ds", [{"id": 1, "cost": 1.0, "day": None}], _ctx(_partitioned_asset(), _RowSchema))

        assert not mock_client.update_table.called


class TestPartitionParam:
    """Partition predicates are typed from the table's column type."""

    def test_param_typed_from_table_column(self):
        table = MagicMock()
        table.schema = [bigquery.SchemaField("day", "DATE")]
        param = _partition_param(table, "day", "2024-01-01")
        assert param.type_ == "DATE"
        assert param.value == "2024-01-01"

    def test_param_falls_back_to_value_type(self):
        table = MagicMock()
        table.schema = []
        assert _partition_param(table, "day", "2024-01-01").type_ == "STRING"
        assert _partition_param(table, "n", 3).type_ == "INT64"

    def test_range_params_are_typed_and_named(self):
        import datetime as dt

        table = MagicMock()
        table.schema = [bigquery.SchemaField("day", "DATE")]
        start = _partition_param(table, "day", dt.date(2024, 2, 1), name="partition_start")
        end = _partition_param(table, "day", dt.date(2024, 3, 1), name="partition_end")
        assert (start.name, start.type_, start.value) == ("partition_start", "DATE", dt.date(2024, 2, 1))
        assert (end.name, end.type_) == ("partition_end", "DATE")

    def test_date_bound_promotes_to_midnight_for_datetime_columns(self):
        import datetime as dt

        table = MagicMock()
        table.schema = [bigquery.SchemaField("ts", "TIMESTAMP")]
        param = _partition_param(table, "ts", dt.date(2024, 2, 1), name="partition_start")
        assert param.type_ == "TIMESTAMP"
        assert param.value == dt.datetime(2024, 2, 1)

    def test_a_bounds_filter_deletes_by_a_half_open_predicate(self):
        import datetime as dt

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.schema = [bigquery.SchemaField("day", "DATE")]
        dest.delete("tbl", "ds", PartitionFilter("day", bounds=(dt.date(2024, 2, 1), dt.date(2024, 3, 1))))
        query = mock_client.query.call_args.args[0]
        assert query.startswith("DELETE FROM")
        assert ">= @partition_start" in query
        assert "< @partition_end" in query
        params = mock_client.query.call_args.kwargs["job_config"].query_parameters
        assert [p.name for p in params] == ["partition_start", "partition_end"]

    def test_a_value_filter_deletes_by_equality_typed_from_the_column(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.schema = [bigquery.SchemaField("day", "DATE")]
        dest.delete("tbl", "ds", PartitionFilter("day", values=("2024-01-01",)))
        assert "IN UNNEST(@partition_values)" in mock_client.query.call_args.args[0]
        job_config = mock_client.query.call_args.kwargs["job_config"]
        assert job_config.query_parameters[0].array_type == "DATE"

    def test_no_filter_truncates_the_table(self):
        dest, mock_client = _make_destination(dataset="ds")
        dest.delete("tbl", "ds", None)
        assert mock_client.query.call_args.args[0].startswith("TRUNCATE TABLE")

    def test_a_view_has_no_rows_to_delete(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.table_type = "VIEW"
        dest.delete("tbl", "ds", None)
        assert not mock_client.query.called

    def test_a_missing_table_has_nothing_to_delete(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")
        dest.delete("tbl", "ds", PartitionFilter("day", values=("2024-01-01",)))
        assert not mock_client.query.called

    def test_select_returns_the_clients_dataframe_natively(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.schema = [bigquery.SchemaField("day", "TIMESTAMP")]
        frame = pd.DataFrame([{"day": "2024-01-01"}])
        mock_client.query.return_value.result.return_value.to_dataframe.return_value = frame
        result = dest.select("tbl", "ds", PartitionFilter("day", values=("2024-01-01",)))
        assert result is frame
        job_config = mock_client.query.call_args.kwargs["job_config"]
        param = job_config.query_parameters[0]
        assert param.array_type == "TIMESTAMP"
        # Date-only strings are coerced to datetime for client serialization
        # (which normalizes them to UTC).
        assert param.values == [datetime.datetime(2024, 1, 1, tzinfo=datetime.UTC)]

    def test_select_on_a_missing_table_is_data_not_found(self):
        from google.cloud.exceptions import NotFound
        from interloper.errors import DataNotFoundError

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")
        with pytest.raises(DataNotFoundError, match="Has the asset been materialized"):
            dest.select("tbl", "ds", None)


@il.source
class _Export(il.Source):
    @il.reference(table="events_*")
    def events(self) -> None:
        """Sharded export tables."""


class TestHead:
    """``head`` lists a table's rows and queries anything else with a limit."""

    def test_a_table_is_listed_without_a_query(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.table_type = "TABLE"
        frame = pd.DataFrame([{"id": 1}])
        mock_client.list_rows.return_value.to_dataframe.return_value = frame

        assert dest.head(_ctx(_plain_asset(), None), 5) is frame
        mock_client.list_rows.assert_called_once_with(mock_client.get_table.return_value, max_results=5)
        assert not mock_client.query.called

    def test_a_view_is_queried_with_a_limit_and_a_billing_cap(self):
        import pandas as pd

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.table_type = "VIEW"
        frame = pd.DataFrame([{"id": 1}])
        mock_client.query.return_value.result.return_value.to_dataframe.return_value = frame

        assert dest.head(_ctx(_plain_asset(), None), 5) is frame
        assert mock_client.query.call_args.args[0] == "SELECT * FROM `test-proj.ds.plain_asset` LIMIT 5"
        assert mock_client.query.call_args.kwargs["job_config"].maximum_bytes_billed == PREVIEW_BYTES_BILLED
        assert not mock_client.list_rows.called

    def test_a_window_is_queried_with_its_filter_a_limit_and_a_billing_cap(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.table_type = "TABLE"
        mock_client.get_table.return_value.schema = [bigquery.SchemaField("day", "DATE")]
        partition = il.TimePartition(datetime.date(2024, 1, 1))

        dest.head(IOContext(asset=_partitioned_asset(), window=partition.window), 3)

        query = mock_client.query.call_args.args[0]
        assert "WHERE" in query
        assert query.endswith("LIMIT 3")
        job_config = mock_client.query.call_args.kwargs["job_config"]
        assert job_config.maximum_bytes_billed == PREVIEW_BYTES_BILLED
        assert [parameter.name for parameter in job_config.query_parameters] == ["partition_start", "partition_end"]
        assert not mock_client.list_rows.called

    def test_a_wildcard_lists_its_newest_table(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.list_tables.return_value = [
            SimpleNamespace(table_id=name) for name in ("events_20261101", "events_20261103", "other", "events_2026")
        ]
        mock_client.get_table.return_value.table_type = "TABLE"

        dest.head(_ctx(_Export(dataset="ds").events, None), 5)

        assert mock_client.get_table.call_args.args[0] == "test-proj.ds.events_20261103"
        mock_client.list_rows.assert_called_once_with(mock_client.get_table.return_value, max_results=5)
        assert not mock_client.query.called

    def test_a_wildcard_covering_no_table_is_data_not_found(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.list_tables.return_value = [SimpleNamespace(table_id="other")]

        with pytest.raises(DataNotFoundError, match=r"No table matches 'test-proj.ds.events_\*'"):
            dest.head(_ctx(_Export(dataset="ds").events, None), 5)

    def test_a_missing_table_is_data_not_found(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("nope")
        with pytest.raises(DataNotFoundError, match="Has the asset been materialized"):
            dest.head(_ctx(_plain_asset(), None), 5)


class TestWholeTableWrite:
    """The whole table is replaced by one ``WRITE_TRUNCATE`` load job; a window is deleted then appended."""

    def test_rows_replace_the_table_in_one_load_job(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.time_partitioning = None

        dest.write(_ctx(_declared_asset(), _RowSchema), [{"id": 1, "cost": 1.0, "day": None}])

        assert not mock_client.query.called
        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
        assert job_config.schema_update_options is None
        assert [field.name for field in job_config.schema] == ["id", "cost", "day"]

    def test_a_missing_table_is_created_from_the_schema_before_the_load(self):
        from google.cloud.exceptions import NotFound

        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = [NotFound("nope"), mock_client.get_table.return_value]

        dest.write(_ctx(_declared_asset(), _RowSchema), [{"id": 1, "cost": 1.0, "day": None}])

        created = mock_client.create_table.call_args.args[0]
        assert [field.name for field in created.schema] == ["id", "cost", "day"]
        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE

    def test_a_partitioned_table_keeps_its_partitioning(self):
        dest, mock_client = _make_destination(dataset="ds")
        partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="day")
        mock_client.get_table.return_value.time_partitioning = partitioning

        dest.write(_ctx(_partitioned_asset(), _RowSchema), [{"id": 1, "cost": 1.0, "day": datetime.date(2024, 1, 1)}])

        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
        assert job_config.time_partitioning == partitioning

    def test_descriptions_are_synced_after_the_load(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.time_partitioning = None
        mock_client.get_table.return_value.schema = [bigquery.SchemaField("id", "INTEGER")]

        dest.write(_ctx(_declared_asset(), _RowSchema), [{"id": 1, "cost": 1.0, "day": None}])

        assert mock_client.get_table.call_count == 2
        assert mock_client.update_table.called

    def test_no_rows_truncate_the_table_without_a_load_job(self):
        dest, mock_client = _make_destination(dataset="ds")

        dest.write(_ctx(_declared_asset(), _RowSchema), [])

        assert mock_client.query.call_args.args[0] == "TRUNCATE TABLE `test-proj.ds.declared_asset`"
        assert not mock_client.load_table_from_dataframe.called

    def test_no_rows_without_a_schema_write_nothing(self):
        dest, mock_client = _make_destination(dataset="ds")

        dest.write(_ctx(_plain_asset(), None), [])

        assert not mock_client.query.called
        assert not mock_client.load_table_from_dataframe.called

    def test_a_window_deletes_its_partitions_then_appends(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.schema = [bigquery.SchemaField("day", "DATE")]
        partition = il.TimePartition(datetime.date(2024, 1, 1))
        context = IOContext(asset=_partitioned_asset(), window=partition.window, schema=_RowSchema)

        dest.write(context, [{"id": 1, "cost": 1.0, "day": datetime.date(2024, 1, 1)}])

        assert mock_client.query.call_args.args[0].startswith("DELETE FROM")
        job_config = mock_client.load_table_from_dataframe.call_args.kwargs["job_config"]
        assert job_config.write_disposition == bigquery.WriteDisposition.WRITE_APPEND


_QUERY = "SELECT 1 AS id, 1.0 AS cost, DATE '2024-01-01' AS day"
_COLUMNS = "`id`, `cost`, `day`"
_SELECT = f"SELECT {_COLUMNS} FROM ({_QUERY})"
_REPLACE = (
    f"MERGE `test-proj.ds.declared_asset` USING ({_SELECT}) ON FALSE "
    f"WHEN NOT MATCHED BY SOURCE THEN DELETE WHEN NOT MATCHED THEN INSERT ({_COLUMNS}) VALUES ({_COLUMNS})"
)


class _GrownSchema(Schema):
    id: int | None = Field(..., description="Row id")
    region: str = Field(..., description="Sales region")


def _calls(mock_client: MagicMock, *names: str) -> list[str]:
    return [call[0] for call in mock_client.mock_calls if call[0] in names]


def _declared_table(mock_client: MagicMock) -> MagicMock:
    table = mock_client.get_table.return_value
    table.table_type = "TABLE"
    table.time_partitioning = None
    table.schema = to_fields(_RowSchema.field_specs())
    return table


class TestQueryWrite:
    """A query runs into the declared table as one statement, replacing every row or inserting into a window."""

    def test_an_unpartitioned_query_replaces_every_row_in_one_statement(self):
        dest, mock_client = _make_destination(dataset="ds")
        _declared_table(mock_client)

        dest.write_query(_ctx(_declared_asset(), _RowSchema), _QUERY)

        assert [call.args[0] for call in mock_client.query.call_args_list] == [_REPLACE]
        assert _calls(mock_client, "get_table", "update_table", "query") == ["get_table", "query"]
        assert not mock_client.load_table_from_dataframe.called

    def test_a_windowed_query_deletes_the_window_then_inserts(self):
        dest, mock_client = _make_destination(dataset="ds")
        _declared_table(mock_client)
        partition = il.TimePartition(datetime.date(2024, 1, 1))
        context = IOContext(asset=_partitioned_asset(), window=partition.window, schema=_RowSchema)

        dest.write_query(context, _QUERY)

        statements = [call.args[0] for call in mock_client.query.call_args_list]
        assert statements[0].startswith("DELETE FROM")
        assert statements[1:] == [f"INSERT INTO `test-proj.ds.partitioned_asset` ({_COLUMNS}) {_SELECT}"]

    def test_a_query_replaces_a_view_of_the_same_name(self):
        dest, mock_client = _make_destination(dataset="ds")
        view = MagicMock(table_type="VIEW")
        mock_client.get_table.side_effect = [view]

        dest.write_query(_ctx(_partitioned_asset(), _RowSchema), _QUERY)

        mock_client.delete_table.assert_called_once_with(view, not_found_ok=True)
        created = mock_client.create_table.call_args.args[0]
        assert [field.name for field in created.schema] == ["id", "cost", "day"]
        assert created.time_partitioning.field == "day"
        assert created.description == "Daily rows."
        dry_run, statement = mock_client.query.call_args_list
        assert (dry_run.args[0], dry_run.kwargs["job_config"].dry_run) == (_SELECT, True)
        assert statement.args[0].startswith("MERGE `test-proj.ds.partitioned_asset`")
        assert _calls(mock_client, "delete_table", "create_table", "query") == [
            "query",
            "delete_table",
            "create_table",
            "query",
        ]

    def test_a_view_whose_query_does_not_compile_is_kept(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value = MagicMock(table_type="VIEW")
        mock_client.query.side_effect = BadRequest("No matching signature for operator >")

        with pytest.raises(BadRequest, match="No matching signature"):
            dest.write_query(_ctx(_declared_asset(), _RowSchema), _QUERY)

        assert not mock_client.delete_table.called
        assert not mock_client.create_table.called

    def test_a_query_adds_the_declared_columns_the_table_lacks(self):
        dest, mock_client = _make_destination(dataset="ds")
        table = _declared_table(mock_client)
        table.schema = [bigquery.SchemaField("id", "INTEGER", description="Row id")]

        dest.write_query(_ctx(_declared_asset(), _GrownSchema), "SELECT 1 AS id, 'EU' AS region")

        updated, fields = mock_client.update_table.call_args.args
        assert fields == ["schema"]
        assert [(field.name, field.mode, field.description) for field in updated.schema] == [
            ("id", "NULLABLE", "Row id"),
            ("region", "NULLABLE", "Sales region"),
        ]
        assert _calls(mock_client, "update_table", "query") == ["update_table", "query"]

    def test_a_failed_query_keeps_the_previous_rows(self):
        dest, mock_client = _make_destination(dataset="ds")
        _declared_table(mock_client)
        mock_client.query.return_value.result.side_effect = RuntimeError("bad query")

        with pytest.raises(RuntimeError, match="bad query"):
            dest.write_query(_ctx(_declared_asset(), _RowSchema), _QUERY)

        assert not mock_client.delete_table.called
        assert [call.args[0] for call in mock_client.query.call_args_list] == [_REPLACE]


class TestDefinition:
    def test_project_is_a_fetch_field(self):
        """The project field resolves its options from the connection via x-fetch."""
        properties = BigQueryDestination.definition().config_schema["properties"]

        assert properties["project"]["x-widget"] == "fetch"
        assert properties["project"]["x-fetch"] == {
            "provider": "connection.projects",
            "label_key": "name",
            "value_key": "project_id",
        }


# -- Views ---------------------------------------------------------------------


class TestViews:
    """Views are plain DDL through the client; references quote the whole path once."""

    def test_reference_backticks_the_whole_path(self):
        destination, _ = _make_destination(dataset="ds")

        @il.asset
        def orders() -> list:
            return []

        assert destination.reference(orders(destinations=[destination])) == TableReference(
            name="`test-proj.ds.orders`", parts=("test-proj", "ds", "orders"), schema=None
        )

    def test_replace_view_issues_create_or_replace(self):
        destination, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.view_query = "SELECT 2 AS total"
        destination.replace_view("totals", None, "SELECT 1 AS total")
        mock_client.query.assert_called_once_with("CREATE OR REPLACE VIEW `test-proj.ds.totals` AS SELECT 1 AS total")
        mock_client.query.return_value.result.assert_called_once()

    def test_replace_view_creates_a_view_that_does_not_exist_yet(self):
        from google.cloud.exceptions import NotFound

        destination, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("missing")
        destination.replace_view("totals", None, "SELECT 1 AS total")
        mock_client.query.assert_called_once()

    def test_replace_view_skips_an_identical_view(self):
        destination, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.return_value.view_query = "SELECT 1 AS total"
        destination.replace_view("totals", None, "SELECT 1 AS total")
        mock_client.query.assert_not_called()

    def test_reaches_bigquery_in_the_same_location(self):
        destination, _ = _make_destination(dataset="ds")
        same_location, _ = _make_destination(dataset="other", _project="other-proj", _id="other")
        assert destination.reaches(same_location)
        other_location = BigQueryDestination(
            id="test", project="p", location="US", connection=GoogleCloudConnection(id="c", service_account_key=_SA_KEY)
        )
        assert not destination.reaches(other_location)
        assert not destination.reaches(il.MemoryDestination(id="memory"))
        assert BigQueryDestination.dialect == "bigquery"


@il.sql_asset(
    compute=il.Sql("bigquery"),
    storage=il.Table(incremental=True, cluster_by=("id",)),
    schema=_RowSchema,
    partitioning=il.TimePartitionConfig(column="day", allow_window=True),
)
def _daily_query() -> str:
    return _QUERY


@il.sql_asset(
    compute=il.Sql("bigquery"),
    storage=il.Table(incremental=True, cluster_by=("id",), partition_by="day"),
    schema=_RowSchema,
)
def _whole_query() -> str:
    return _QUERY


class TestIncrementalQueryWrite:
    """An incremental table replaces one day per job, is clustered, and a whole one is stored partitioned."""

    def test_a_day_is_replaced_by_one_job_writing_its_partition(self):
        dest, mock_client = _make_destination(dataset="ds")
        _declared_table(mock_client)
        partition = il.TimePartition(datetime.date(2024, 1, 1))
        dest.write_query(IOContext(asset=_daily_query(), window=partition.window, schema=_RowSchema), _QUERY)

        (statement,) = mock_client.query.call_args_list
        config = statement.kwargs["job_config"]
        assert statement.args[0] == _SELECT
        assert config.destination.table_id == "daily_query$20240101"
        assert config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
        assert config.labels == {"interloper_asset": "daily_query"}

    def test_a_new_table_takes_the_query_types_and_is_clustered_and_partitioned(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("missing")
        record = bigquery.SchemaField("id", "RECORD", fields=[bigquery.SchemaField("a", "STRING")])
        mock_client.query.return_value.schema = [record]
        partition = il.TimePartition(datetime.date(2024, 1, 1))
        dest.write_query(IOContext(asset=_daily_query(), window=partition.window, schema=_RowSchema), _QUERY)

        created = mock_client.create_table.call_args.args[0]
        assert [(field.name, field.field_type) for field in created.schema] == [("id", "RECORD")]
        assert created.time_partitioning.field == "day"
        assert created.clustering_fields == ["id"]

    def test_a_whole_table_is_stored_partitioned_on_its_partition_by(self):
        dest, mock_client = _make_destination(dataset="ds")
        mock_client.get_table.side_effect = NotFound("missing")
        mock_client.query.return_value.schema = []
        dest.write_query(_ctx(_whole_query(), _RowSchema), _QUERY)

        created = mock_client.create_table.call_args.args[0]
        assert created.time_partitioning.field == "day"
        assert mock_client.query.call_args.args[0].startswith("MERGE `test-proj.ds.whole_query`")

    def test_a_whole_table_stored_another_way_is_reported_and_replaced(self):
        dest, mock_client = _make_destination(dataset="ds")
        stale = _declared_table(mock_client)
        stale.clustering_fields = None
        mock_client.query.return_value.schema = []
        assert dest.stored_otherwise(_whole_query())
        assert not dest.stored_otherwise(_declared_asset())

        dest.write_query(_ctx(_whole_query(), _RowSchema), _QUERY)

        mock_client.delete_table.assert_called_once_with(stale, not_found_ok=True)
        assert mock_client.create_table.call_args.args[0].time_partitioning.field == "day"

    def test_modified_times_come_from_metadata_only(self):
        dest, mock_client = _make_destination()
        mock_client.get_table.return_value = MagicMock(modified="then", num_rows=3)
        day = il.TimePartition(datetime.date(2026, 11, 24))
        assert dest.partition_modified(("p", "analytics_1", "events_*"), day) == "then"
        mock_client.get_table.assert_called_with("p.analytics_1.events_20261124")
        mock_client.query.assert_not_called()

    def test_an_empty_partition_counts_as_not_built(self):
        dest, mock_client = _make_destination()
        mock_client.get_table.return_value = MagicMock(modified="then", num_rows=0)
        assert dest.partition_modified(("p", "d", "t"), il.TimePartition(datetime.date(2026, 11, 24))) is None

    def test_changed_days_are_read_from_partition_metadata(self):
        dest, mock_client = _make_destination()
        mock_client.query.return_value.result.return_value = [SimpleNamespace(day=datetime.date(2026, 3, 2))]
        since = datetime.datetime(2026, 11, 30, tzinfo=datetime.UTC)
        assert dest.changed_days(("p", "d", "fact_events__1"), since) == [datetime.date(2026, 3, 2)]
        assert "`p.d.INFORMATION_SCHEMA.PARTITIONS`" in mock_client.query.call_args.args[0]


class TestAmbientCredentials:
    def test_no_connection_falls_back_to_application_default_credentials(self, monkeypatch):
        dest = BigQueryDestination(id="bq", project="p", location="EU")  # ty: ignore[missing-argument]
        monkeypatch.setattr("google.auth.default", lambda: (MagicMock(), "p"))
        monkeypatch.setattr("interloper_google_cloud.bigquery.destination.bigquery.Client", MagicMock())
        assert dest.client is not None
