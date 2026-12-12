"""Tests for the GA4 star schema prototype: its configuration, schemas and rendered SQL."""

import datetime as dt

import interloper as il
import pytest
from interloper.errors import ConfigError

from interloper_assets.google_analytics_4.star_schema.queries import (
    dim_properties_sql,
    dim_users_sql,
    fact_events_sql,
    fact_items_sql,
    fact_page_views_sql,
    fact_refunds_sql,
    fact_sessions_sql,
    fact_transactions_sql,
    quality_daily_sql,
)
from interloper_assets.google_analytics_4.star_schema.source import GoogleAnalytics4StarSchema

DAY = dt.date(2026, 11, 24)


class TestConfiguration:
    def test_tables_carry_the_property(self):
        star = GoogleAnalytics4StarSchema(property_id="123")
        assert (star.fact_events.table, star.fact_sessions.table) == ("fact_events__123", "fact_sessions__123")

    def test_promoted_parameters_extend_the_fact_events_schema(self):
        star = GoogleAnalytics4StarSchema(
            property_id="123",
            event_parameters=[{"name": "page_type"}, {"name": "results", "type": "int"}],
            user_properties=[{"name": "tier", "type": "string"}],
        )
        schema = star.fact_events.effective_schema()
        assert schema is not None
        fields = schema.model_fields
        assert list(fields)[-3:] == ["ep_page_type", "ep_results", "up_tier"]
        assert fields["ep_results"].annotation == int | None
        assert star.fact_sessions.effective_schema() is type(star.fact_sessions).schema

    def test_a_parameter_name_must_be_a_column_name(self):
        with pytest.raises(ValueError, match="cannot be a column name"):
            GoogleAnalytics4StarSchema(event_parameters=[{"name": "page-type"}])


class TestFactEventsSql:
    def test_reads_only_the_shard_of_its_day(self):
        sql = fact_events_sql("`p.analytics_1.events_*`", "1", DAY, None, [], [])
        assert "WHERE _TABLE_SUFFIX = '20261124'" in sql
        assert "CAST(NULL AS DATETIME) AS event_at_local" in sql

    def test_promoted_parameters_leave_the_extra_array(self):
        sql = fact_events_sql("`t`", "1", DAY, "Europe/Zurich", [("page_type", "string")], [("tier", "int")])
        assert "AS ep_page_type" in sql
        assert "AS up_tier" in sql
        assert "'page_type'" in sql.split("AS event_params_extra")[0].rsplit("WHERE key NOT IN", 1)[1]
        assert sql.rstrip().endswith("up_tier\nFROM derived")

    def test_a_standard_parameter_cannot_be_configured_again(self):
        with pytest.raises(ConfigError, match="currency"):
            fact_events_sql("`t`", "1", DAY, None, [("currency", "string")], [])

    def test_configured_values_are_escaped(self):
        sql = fact_events_sql("`t`", "1", DAY, "Europe/Zurich'; DROP", [], [])
        assert "'Europe/Zurich\\'; DROP'" in sql


class TestFactSessionsSql:
    def test_reads_its_day_and_the_next_and_keeps_sessions_started_on_it(self):
        sql = fact_sessions_sql("`t`", DAY, None)
        assert "event_date IN (DATE '2026-11-24', DATE '2026-11-25')" in sql
        assert "HAVING MIN(event_date) = DATE '2026-11-24'" in sql

    def test_a_session_that_started_the_day_before_gets_no_second_row(self):
        sql = fact_sessions_sql("`t`", DAY, "Europe/Zurich")
        assert "WHERE event_date = DATE '2026-11-23' AND session_key IS NOT NULL" in sql
        assert "DATE(TIMESTAMP_SECONDS(ga_session_id), 'Europe/Zurich') < DATE '2026-11-24'" in sql
        assert "session_key NOT IN (SELECT session_key FROM started_earlier)" in sql
        assert GoogleAnalytics4StarSchema.fact_sessions.storage == il.Table(
            incremental=True, cluster_by=("session_key",), input_offsets=(-1, 0, 1)
        )

    def test_traffic_reads_fields_and_the_record_comes_from_session_start(self):
        sql = fact_sessions_sql("`t`", DAY, None)
        assert "session_traffic_source_last_click.cross_channel_campaign.source AS cross_source" in sql
        assert "event_name = 'session_start'" in sql
        assert "start_record.record AS session_traffic_source_last_click" in sql


class TestFactPageViewsSql:
    def test_orders_over_three_days_and_writes_one(self):
        sql = fact_page_views_sql("`t`", DAY)
        assert "event_date IN (DATE '2026-11-23', DATE '2026-11-24', DATE '2026-11-25')" in sql
        assert sql.rstrip().endswith("WHERE event_date = DATE '2026-11-24'")


class TestFactItemsSql:
    def test_unnests_the_items_of_its_day(self):
        sql = fact_items_sql("`t`", DAY)
        assert "UNNEST(e.items) AS it WITH OFFSET AS item_index" in sql
        assert "WHERE e.event_date = DATE '2026-11-24'" in sql


class TestFactTransactionsSql:
    def test_keeps_the_transactions_first_bought_on_its_day(self):
        sql = fact_transactions_sql("`t`", DAY, 7, None)
        assert "event_date BETWEEN DATE '2026-11-17' AND DATE '2026-12-01' AND event_name = 'purchase'" in sql
        assert sql.rstrip().endswith("WHERE first.transaction_date = DATE '2026-11-24'")
        assert "refund" not in sql

    def test_a_key_stored_on_an_earlier_day_opens_no_row(self):
        sql = fact_transactions_sql("`t`", DAY, 7, "`self`")
        assert (
            "transaction_key NOT IN (SELECT transaction_key FROM `self` WHERE transaction_date < DATE '2026-11-24'"
            in sql
        )

    def test_rebuilds_when_a_purchase_within_the_window_changes(self):
        storage = GoogleAnalytics4StarSchema.fact_transactions.storage
        assert isinstance(storage, il.Table)
        assert storage.input_offsets == tuple(range(-7, 8))


class TestFactRefundsSql:
    def test_reads_the_refunds_of_its_day(self):
        sql = fact_refunds_sql("`t`", DAY)
        assert "WHERE event_date = DATE '2026-11-24' AND event_name = 'refund'" in sql
        assert "AS transaction_key" in sql


class TestDimUsersSql:
    def test_a_first_build_reads_every_day(self):
        sql = dim_users_sql("`t`", None, None, None)
        assert "event_date >=" not in sql
        assert "UNION ALL" not in sql

    def test_a_normal_run_merges_the_table_with_exactly_the_changed_days(self):
        sql = dim_users_sql("`t`", "`self`", [DAY, dt.date(2026, 3, 2)], "Europe/Zurich")
        assert "event_date IN (DATE '2026-11-24', DATE '2026-03-02')" in sql
        assert "FROM `self`" in sql
        assert "DATE(first_touch_at, 'Europe/Zurich') BETWEEN DATE '2019-01-01'" in sql

    def test_no_changed_day_reads_no_event(self):
        assert "WHERE FALSE" in dim_users_sql("`t`", "`self`", [], None)


class TestDimPropertiesSql:
    def test_reads_no_table(self):
        sql = dim_properties_sql("1", "p.analytics_1", None, None, "q.ga4")
        assert "FROM" not in sql
        assert "CAST(NULL AS STRING) AS timezone" in sql


class TestQualityDailySql:
    def test_counts_its_day_only(self):
        sql = quality_daily_sql("`t`", DAY)
        assert sql.count("WHERE event_date = DATE '2026-11-24'") == 2
        assert "pii_email_events" in sql
