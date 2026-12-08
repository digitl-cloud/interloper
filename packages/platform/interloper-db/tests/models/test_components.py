"""Tests for the behaviour on ``interloper_db.models.components``.

The row carries a little logic beyond its declarations: resolving an owned
asset's parent key, merging and reading machine-owned state without touching
the spec, and reading whether its config leaves it enabled.
"""

from __future__ import annotations

import datetime as dt
from uuid import uuid4

import pydantic
import pytest
from interloper.errors import ConfigError
from sqlalchemy import Engine
from sqlmodel import Session, select

from interloper_db import DecryptionError
from interloper_db.models import Component, ComponentRelation

_ORG = uuid4()


class TestQualifiedKey:
    """A source-owned asset is named by its source's key and its own, the catalog's form."""

    def test_a_parentless_row_is_its_bare_key(self):
        assert Component(org_id=_ORG, kind="source", key="demo_source").qualified_key == "demo_source"

    def test_an_owned_asset_is_qualified_by_its_source(self):
        source = Component(org_id=_ORG, kind="source", key="demo_source")

        assert Component(org_id=_ORG, kind="asset", key="a", parent=source).qualified_key == "demo_source.a"


def _fake_encrypt(data: bytes) -> bytes:
    return b"ENC:" + data


def _fake_decrypt(data: bytes) -> bytes:
    return data.removeprefix(b"ENC:")


class TestConfigPayload:
    """A sensitive kind's config is stored encrypted unless opted out; any other kind's in plain ``config``."""

    @pytest.mark.parametrize(
        ("encrypted", "stored"), [(None, b'ENC:{"a": 1}'), (True, b'ENC:{"a": 1}'), (False, b'{"a": 1}')]
    )
    def test_a_sensitive_payload_is_encrypted_unless_opted_out(self, encrypted: bool | None, stored: bytes):
        row = Component(org_id=_ORG, kind="connection", key="shop_connection")

        row.write_config({"a": 1}, encrypt=_fake_encrypt, encrypted=encrypted)

        assert (row.data, row.encrypted, row.config) == (stored, stored.startswith(b"ENC:"), None)
        assert row.read_config(_fake_decrypt) == {"a": 1}

    @pytest.mark.parametrize("encrypted", [None, False])
    def test_with_encryption_off_a_sensitive_payload_is_stored_in_plaintext(self, encrypted: bool | None):
        row = Component(org_id=_ORG, kind="connection", key="shop_connection")

        row.write_config({"a": 1}, encrypt=None, encrypted=encrypted)

        assert (row.data, row.encrypted) == (b'{"a": 1}', False)
        assert row.read_config(None) == {"a": 1}

    def test_with_encryption_off_asking_for_an_encrypted_payload_is_refused(self):
        row = Component(org_id=_ORG, kind="connection", key="shop_connection")

        with pytest.raises(ConfigError, match=r"encryption is off \(encryption\.enabled\)"):
            row.write_config({"a": 1}, encrypt=None, encrypted=True)

    def test_any_other_kind_is_stored_in_plain_config(self):
        row = Component(org_id=_ORG, kind="source", key="demo_source")

        row.write_config({"a": 1}, encrypt=_fake_encrypt, encrypted=None)

        assert (row.config, row.data, row.read_config(None)) == ({"a": 1}, None, {"a": 1})

    def test_no_payload_reads_empty(self):
        assert Component(org_id=_ORG, kind="connection", key="shop_connection").read_config(None) == {}

    def test_an_encrypted_payload_read_with_encryption_off_is_an_actionable_error(self):
        row = Component(org_id=_ORG, kind="connection", key="shop_connection")
        row.write_config({"a": 1}, encrypt=_fake_encrypt, encrypted=None)

        with pytest.raises(DecryptionError, match=r"encrypted but encryption is off \(encryption\.enabled\)"):
            row.read_config(None)

    def test_a_payload_the_key_cannot_decrypt_is_an_actionable_error(self):
        row = Component(org_id=_ORG, kind="connection", key="shop_connection")
        row.write_config({"a": 1}, encrypt=_fake_encrypt, encrypted=None)

        def wrong_key(data: bytes) -> bytes:
            raise ValueError("bad key")

        with pytest.raises(DecryptionError, match="may be wrong"):
            row.read_config(wrong_key)


class TestStampState:
    """State is machine-owned and merges over what is already there."""

    def test_it_merges_rather_than_replaces(self):
        row = Component(org_id=_ORG, kind="job", key="cron_job", state={"next_run_at": "x"})

        row.stamp_state(last_run_at="y")

        assert row.state == {"next_run_at": "x", "last_run_at": "y"}

    def test_a_later_stamp_wins(self):
        row = Component(org_id=_ORG, kind="job", key="cron_job", state={"next_run_at": "x"})

        row.stamp_state(next_run_at="y")

        assert row.state == {"next_run_at": "y"}

    def test_datetimes_are_stored_as_aware_iso_strings(self):
        # Lexicographic comparison in SQL then stays chronological.
        row = Component(org_id=_ORG, kind="job", key="cron_job")
        stamp = dt.datetime(2026, 6, 1, 12, 30, tzinfo=dt.UTC)

        row.stamp_state(next_run_at=stamp)

        assert row.state is not None
        stored = row.state["next_run_at"]
        assert isinstance(stored, str)
        assert dt.datetime.fromisoformat(stored) == stamp

    def test_none_clears_a_field(self):
        row = Component(org_id=_ORG, kind="job", key="cron_job", state={"next_run_at": "x"})

        row.stamp_state(next_run_at=None)

        assert row.state is not None
        assert row.state["next_run_at"] is None

    def test_the_spec_is_untouched(self):
        row = Component(org_id=_ORG, kind="job", key="cron_job", config={"cron": "0 2 * * *"})

        row.stamp_state(next_run_at=None)

        assert row.config == {"cron": "0 2 * * *"}

    def test_a_shape_the_kind_does_not_declare_is_rejected(self):
        row = Component(org_id=_ORG, kind="job", key="cron_job")

        with pytest.raises(pydantic.ValidationError):
            row.stamp_state(next_run_at=object())


class TestStateDatetime:
    """State timestamps read back aware, naive ones as UTC."""

    def test_an_aware_stamp_round_trips(self):
        stamp = dt.datetime(2026, 6, 1, 12, 30, tzinfo=dt.UTC)
        row = Component(org_id=_ORG, kind="job", key="cron_job")
        row.stamp_state(next_run_at=stamp)

        assert row.state_datetime("next_run_at") == stamp

    def test_a_naive_value_reads_as_utc(self):
        row = Component(org_id=_ORG, kind="job", key="cron_job", state={"next_run_at": "2026-06-01T12:30:00"})

        assert row.state_datetime("next_run_at") == dt.datetime(2026, 6, 1, 12, 30, tzinfo=dt.UTC)

    def test_an_absent_key_reads_none(self):
        row = Component(org_id=_ORG, kind="job", key="cron_job", state={"next_run_at": None})

        assert row.state_datetime("next_run_at") is None
        assert row.state_datetime("last_run_at") is None


class TestStateText:
    """State text reads back as stored, absent or empty as None."""

    def test_a_stamped_value_round_trips(self):
        row = Component(org_id=_ORG, kind="hook", key="webhook_hook")
        row.stamp_state(last_error="no route")

        assert row.state_text("last_error") == "no route"

    def test_a_cleared_or_absent_key_reads_none(self):
        row = Component(org_id=_ORG, kind="hook", key="webhook_hook")
        row.stamp_state(last_error=None)

        assert row.state_text("last_error") is None
        assert row.state_text("last_run_id") is None
        empty = Component(org_id=_ORG, kind="hook", key="webhook_hook", state={"last_error": ""})
        assert empty.state_text("last_error") is None


class TestEnabled:
    """A row is enabled unless its config says otherwise."""

    def test_a_row_without_the_flag_is_enabled(self):
        assert Component(org_id=_ORG, kind="job", key="cron_job", config={"cron": "0 2 * * *"}).enabled
        assert Component(org_id=_ORG, kind="source", key="demo_source").enabled

    def test_a_false_flag_disables_it(self):
        assert not Component(org_id=_ORG, kind="job", key="cron_job", config={"enabled": False}).enabled

    def test_a_null_flag_reads_enabled(self):
        assert Component(org_id=_ORG, kind="job", key="cron_job", config={"enabled": None}).enabled


class TestStart:
    """An asset row's history start is its own, else its source's."""

    def test_an_asset_reads_its_sources_start_until_it_sets_its_own(self):
        source = Component(org_id=_ORG, kind="source", key="demo_source", config={"start": "2026-01-01"})
        plain = Component(org_id=_ORG, kind="asset", key="a", parent_id=source.id, parent=source)
        own = Component(
            org_id=_ORG, kind="asset", key="b", parent_id=source.id, parent=source, config={"start": "2026-03-01"}
        )

        assert (plain.start, own.start) == (dt.date(2026, 1, 1), dt.date(2026, 3, 1))

    def test_no_start_anywhere_is_none(self):
        assert Component(org_id=_ORG, kind="asset", key="demo_asset").start is None


class TestComponentRelation:
    """A relation row is keyed by ``(from_id, name, to_id)``, no ``type``/``slot``."""

    def test_relation_row_is_keyed_by_name(self, component_db: Engine) -> None:
        with Session(component_db) as session:
            src = Component(org_id=_ORG, kind="source", key="s")
            dst = Component(org_id=_ORG, kind="destination", key="d")
            session.add_all([src, dst])
            session.flush()
            session.add(
                ComponentRelation(
                    from_id=src.id,
                    relation="destinations",
                    to_id=dst.id,
                    org_id=_ORG,
                    from_kind="source",
                    to_kind="destination",
                )
            )
            session.commit()

            row = session.exec(select(ComponentRelation)).one()

            assert row.relation == "destinations"
            assert not hasattr(row, "slot")
            assert not hasattr(row, "type")
