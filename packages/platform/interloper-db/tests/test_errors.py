"""Tests for ``interloper_db.errors``."""

import importlib
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from interloper.errors import ConfigError, InterloperError
from pydantic import BaseModel, ValidationError, field_validator

import interloper_db
from interloper_db import (
    ComponentLoadError,
    ConflictError,
    InUseError,
    NotFoundError,
    QuotaExceededError,
    SQLiteRevisionError,
)
from interloper_db.models import Component
from interloper_db.store import ComponentRef, Store

PLATFORM_ERRORS = [
    "NotFoundError",
    "ConflictError",
    "InUseError",
    "QuotaExceededError",
    "ComponentLoadError",
    "DecryptionError",
    "SQLiteRevisionError",
]


@pytest.mark.parametrize("name", PLATFORM_ERRORS)
def test_the_platform_errors_live_in_the_db_package(name: str) -> None:
    """Each platform error is exported by ``interloper_db`` and is still an ``InterloperError``."""
    error_class = getattr(interloper_db, name)

    assert issubclass(error_class, InterloperError)
    assert not hasattr(importlib.import_module("interloper.errors"), name)


class TestNotFoundError:
    """A missing record, reported in the words it was raised with."""

    def test_the_message_is_not_quoted_like_a_key_error(self):
        assert str(NotFoundError("Run 1 not found")) == "Run 1 not found"

    def test_it_still_catches_as_a_key_error(self):
        with pytest.raises(KeyError):
            raise NotFoundError("Run 1 not found")


class TestConflictError:
    """A request that is well-formed but refused by the record's current state."""

    def test_a_refused_deletion_is_a_conflict(self):
        assert issubclass(InUseError, ConflictError)

    def test_it_still_catches_as_a_value_error(self):
        with pytest.raises(ValueError, match="already success"):
            raise ConflictError("Run 1 is already success")


class TestInUseError:
    """A delete refused because other records point at the target."""

    def test_referrers_are_carried_for_the_api_to_surface(self, store: Store):
        org_id = uuid4()
        referrers = [
            ComponentRef.from_row(
                Component(id=uuid4(), org_id=org_id, kind="job", key="nightly", name="Nightly"),
                store.collection(org_id),
            )
        ]

        error = InUseError("Still referenced", referrers=referrers)

        assert str(error) == "Still referenced"
        assert error.referrers == referrers

    def test_no_referrers_becomes_an_empty_list(self):
        assert InUseError("Still referenced").referrers == []


class TestQuotaExceededError:
    """The structured fields an HTTP 429 renders from."""

    def test_the_quota_context_is_carried(self):
        error = QuotaExceededError("Too many sources", quota="max_sources", limit=10, used=10)

        assert str(error) == "Too many sources"
        assert (error.quota, error.limit, error.used) == ("max_sources", 10, 10)


class Totals(BaseModel):
    """A model whose token validator raises a plain error quoting its input, or a framework one."""

    token: str
    port: int = 0

    @field_validator("token")
    @classmethod
    def _check_token(cls, value: str) -> str:
        """Refuse every token, quoting it unless it names a vault path.

        Args:
            value: The token given.

        Raises:
            ConfigError: For a token naming a vault path, with a message quoting no value.
            ValueError: For any other token, with a message quoting it.
        """
        if value.startswith("vault:"):
            raise ConfigError("token must be a literal, not a vault path")
        raise ValueError(f"token {value} is malformed")


def _refusal(payload: dict) -> ValidationError:
    """The error ``Totals`` refuses a payload with.

    Args:
        payload: The fields given to the model.

    Returns:
        The validation error.
    """
    with pytest.raises(ValidationError) as raised:
        Totals.model_validate(payload)
    return raised.value


class TestComponentLoadError:
    """A load failure named by its component, its failing model, its fields and their failure kinds, never a value."""

    _ID = UUID("6f1c0b2e-8a5d-4c3e-9b7a-1d2e3f4a5b6c")
    _PREFIX = f"Asset 'shop.totals' ({_ID}) can no longer be loaded: "

    def test_a_validation_error_names_the_model_and_each_field_with_its_failure_kind(self):
        error = ComponentLoadError.from_exception(
            "asset", "shop.totals", self._ID, _refusal({"token": "s3cret-value", "port": "s3cret-port"})
        )

        assert str(error) == self._PREFIX + "Totals: token (value_error); port (int_parsing)"

    def test_a_missing_field_is_named_as_missing(self):
        error = ComponentLoadError.from_exception("asset", "shop.totals", self._ID, _refusal({}))

        assert str(error) == self._PREFIX + "Totals: token (missing)"

    def test_a_validator_message_never_reaches_the_error(self):
        error = ComponentLoadError.from_exception("asset", "shop.totals", self._ID, _refusal({"token": "s3cret-value"}))

        assert "s3cret-value" not in str(error)
        assert "malformed" not in str(error)

    def test_a_framework_error_raised_by_a_validator_keeps_its_message(self):
        error = ComponentLoadError.from_exception(
            "asset", "shop.totals", self._ID, _refusal({"token": "vault:s3cret-path"})
        )

        assert str(error) == self._PREFIX + "Totals: token (value_error): token must be a literal, not a vault path"

    def test_a_framework_error_raised_on_its_own_keeps_its_message(self):
        error = ComponentLoadError.from_exception(
            "asset", "shop.totals", self._ID, ConfigError("Totals declares no field or relation 'retired'")
        )

        assert str(error) == self._PREFIX + "ConfigError: Totals declares no field or relation 'retired'"


class TestSQLiteRevisionError:
    """A SQLite file this release cannot serve, named with both revisions for what owns it to act on."""

    def test_the_file_and_both_revisions_are_carried(self):
        path = Path("/work/acme/.interloper/interloper.db")

        error = SQLiteRevisionError(path, "0004", "0006")

        assert (error.path, error.revision, error.head) == (path, "0004", "0006")

    def test_the_message_says_how_to_start_afresh(self):
        error = SQLiteRevisionError(Path("/work/acme/.interloper/interloper.db"), "0004", "0006")

        assert str(error) == (
            "the SQLite database /work/acme/.interloper/interloper.db is at revision 0004, and this release needs "
            "0006. SQLite databases are never migrated: delete it, with its -wal and -shm files, to start afresh."
        )
